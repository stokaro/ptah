package atlasschema

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/renderer"
	"ptah.run/dbschema"
	"ptah.run/internal/deferral"
	"ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/sqliterebuild"
	"ptah.run/migration/migrator"
)

// applyUnits preflights the complete batch before opening a transaction. The
// transaction repeats validation so switching executors cannot bypass it. A
// statement that gives an object to a role the server does not hold refuses
// the batch before it sends anything; see [refuseMissingOwners]. The batch is
// Ptah's own plan, so it runs on a session that refuses a statement that would
// change a value to fit its column; see
// [dbschema.DatabaseConnection.WithStoredValuesKept]. That session refuses a
// statement it cannot read, and the whole batch is read first, so such a
// statement refuses the batch before any of it is sent.
//
// rescan reads the rows of the batch's value-changing column type changes
// again where the batch runs, under the engine's scan lock, so no row written
// after that read reaches the statement that converts its column; see
// [roundingscan.Rescan.Run]. A batch with such a change runs on one pinned
// session, which the lock, the read and the statements share. So does a batch
// that changes the role of its session: without a transaction the pool could
// run the statements after a SET ROLE on another connection, as another role.
func applyUnits(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	mode migrator.MigrationTxMode,
	units []renderer.Fragment,
	rescan roundingscan.Rescan,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	prepared, statements, err := cloneApplyUnits(units)
	if err != nil {
		return err
	}
	// The statements arrive cut as the session reads them. The checks below,
	// and the others that read a plan's statements, scan each one with the
	// dialect's default rule; the backslashmode package says why that cannot
	// hide a statement on a session whose sql_mode names NO_BACKSLASH_ESCAPES.
	if err := validateApplyUnits(ctx, conn.Writer(), prepared, statements); err != nil {
		return err
	}
	if err := refuseMissingOwners(ctx, conn, statements); err != nil {
		return err
	}
	return conn.WithStoredValuesKept(ctx, func(session *dbschema.DatabaseConnection) error {
		if err := session.PreflightStoredValues(statements); err != nil {
			return err
		}
		if len(rescan.Changes) == 0 && !changesRole(statements) {
			return settledUnitBatch(ctx, session, mode, prepared, statements, rescan)
		}
		return session.WithSessionOrCurrent(ctx, func(pinned *dbschema.DatabaseConnection) error {
			return settledUnitBatch(ctx, pinned, mode, prepared, statements, rescan)
		})
	})
}

// changesRole reports whether one of statements makes its session act as
// another role.
func changesRole(statements []string) bool {
	return slices.ContainsFunc(statements, func(statement string) bool {
		words := strings.Fields(statement)
		return len(words) > 2 && strings.EqualFold(words[0], "SET") && strings.EqualFold(words[1], "ROLE")
	})
}

// settledUnitBatch is [executeUnitBatch] run as one run of statements: a
// statement whose outcome a later statement of the batch settles, such as an
// Oracle routine created before the routine it calls, is judged after the last
// one, while the session that sent it is still held (see internal/deferral).
func settledUnitBatch(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	mode migrator.MigrationTxMode,
	prepared []renderer.Fragment,
	statements []string,
	rescan roundingscan.Rescan,
) error {
	return deferral.Within(ctx, func(ctx context.Context) error {
		return executeUnitBatch(ctx, conn, mode, prepared, statements, rescan)
	})
}

// executeUnitBatch sends the validated batch on conn under mode, reading the
// rows of rescan's changes where the batch runs them; see [applyUnits].
func executeUnitBatch(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	mode migrator.MigrationTxMode,
	prepared []renderer.Fragment,
	statements []string,
	rescan roundingscan.Rescan,
) error {
	run := func(ctx context.Context, exec catalog.SchemaExecutor, from, to int) error {
		return executeApplyRange(ctx, exec, prepared, statements, from, to)
	}
	// A provider's executor runs the batch as one dispatch, so no lock
	// statement can stand between its units.
	scanned := statements
	if _, provided := conn.Writer().(dbschema.UnitExecutor); provided {
		scanned = nil
	}
	switch mode {
	case migrator.MigrationTxModeNone:
		return rescan.Run(ctx, conn, nil, scanned, len(prepared), run)
	case migrator.MigrationTxModeFile, migrator.MigrationTxModeAll:
		if !sqliterebuild.OpensTransaction(conn) {
			// A server that refuses a schema statement inside a transaction
			// runs the batch without one in every mode, native units as well
			// as SQL; the SQL path reaches the same answer through
			// sqliterebuild.BeginTransaction.
			return rescan.Run(ctx, conn, nil, scanned, len(prepared), run)
		}
		tx, err := beginUnitTransaction(ctx, conn, statements)
		if err != nil {
			return fmt.Errorf("begin schema apply transaction: %w", err)
		}
		if err := rescan.Run(ctx, conn, tx, scanned, len(prepared), run); err != nil {
			if rollbackErr := tx.Rollback(); rollbackErr != nil {
				return errors.Join(err, rollbackErr)
			}
			// Engines with rollback-survivor logic can leave schema changes
			// behind even when Rollback itself succeeds.
			if conn.Info().Capabilities.Has(capability.TransactionalDDL) &&
				builtin.Lookup(conn.Info().Dialect).RollbackSurvivors == nil &&
				!errors.Is(err, ptaherr.ErrOutcomeUnknown) {
				return &rolledBackApplyError{err: err}
			}
			return err
		}
		if err := tx.Commit(); err != nil {
			failed := &failedCommitError{statements: len(prepared), err: err}
			return fmt.Errorf("commit schema apply transaction: %w", errors.Join(failed, tx.Rollback()))
		}
		return nil
	default:
		return fmt.Errorf("invalid tx-mode %q", mode)
	}
}

// rolledBackApplyError records that a target with transactional DDL undid every
// dispatched unit after an execution error. It keeps the original error for diagnostics.
type rolledBackApplyError struct{ err error }

func (e *rolledBackApplyError) Error() string { return e.err.Error() }

func (e *rolledBackApplyError) Unwrap() error { return e.err }

// failedCommitError is the failure of the commit that ends an apply, which the
// report tells from a failed statement. It adds nothing to the message.
type failedCommitError struct {
	statements int
	err        error
}

func (e *failedCommitError) Error() string { return e.err.Error() }

func (e *failedCommitError) Unwrap() error { return e.err }

// A nil statement projection marks a native batch; an empty SQL batch has an
// allocated empty projection. No native value is represented by a SQL string.
func cloneApplyUnits(units []renderer.Fragment) ([]renderer.Fragment, []string, error) {
	prepared := make([]renderer.Fragment, len(units))
	statements := make([]string, 0, len(units))
	native := false
	for i, unit := range units {
		cloned, err := unit.Clone()
		if err != nil {
			return nil, nil, err
		}
		if cloned.Annotation != nil {
			return nil, nil, fmt.Errorf("%w: annotation is not an execution unit", renderer.ErrInvalidResult)
		}
		prepared[i] = cloned
		native = native || cloned.Native != nil
		statements = append(statements, cloned.SQL)
	}
	if native {
		statements = nil
	}
	return prepared, statements, nil
}

func validateApplyUnits(ctx context.Context, executor catalog.SchemaExecutor, units []renderer.Fragment, statements []string) error {
	if typed, ok := executor.(dbschema.UnitExecutor); ok {
		return typed.ValidateUnits(ctx, units)
	}
	if slices.ContainsFunc(units, func(unit renderer.Fragment) bool { return len(unit.Inputs) != 0 }) {
		return fmt.Errorf("%w: executor does not support approved execution inputs", ptaherr.ErrUnsupportedFeature)
	}
	if statements == nil {
		return fmt.Errorf("%w: executor does not support native operations", ptaherr.ErrUnsupportedFeature)
	}
	return ctx.Err()
}

// executeApplyRange runs units [from, to) of a batch, whose statements are
// statements (nil for a native batch), and reports a failed statement at its
// position in the whole batch.
func executeApplyRange(
	ctx context.Context,
	executor catalog.SchemaExecutor,
	units []renderer.Fragment,
	statements []string,
	from, to int,
) error {
	var part []string
	if statements != nil {
		part = statements[from:to]
	}
	err := executeApplyUnits(ctx, executor, units[from:to], part)
	if failure, ok := errors.AsType[*migrator.MigrationExecutionError](err); ok && (from > 0 || to < len(units)) {
		failure.StatementIndex += from
		failure.Total = len(units)
	}
	return err
}

func executeApplyUnits(ctx context.Context, executor catalog.SchemaExecutor, units []renderer.Fragment, statements []string) error {
	if err := validateApplyUnits(ctx, executor, units, statements); err != nil {
		return err
	}
	if typed, ok := executor.(dbschema.UnitExecutor); ok {
		// A unit executor tells the witness itself when the batch leaves, because
		// it can still refuse on the way: an input whose variable is not set, or
		// a lock lost since the validation above.
		return typed.ExecuteUnits(ctx, units)
	}
	return executeApplyStatements(ctx, executor, statements)
}

func beginUnitTransaction(ctx context.Context, conn *dbschema.DatabaseConnection, statements []string) (catalog.SchemaTransaction, error) {
	if statements == nil {
		return conn.SchemaWriter().BeginTransaction(ctx)
	}
	return sqliterebuild.BeginTransaction(ctx, conn, statements)
}
