package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/pgsnapshot"
)

// CaptureStartingPoint records the database as it stands, for a dev database
// an atlas.hcl docker block provisioned, whose state after the provisioning
// is its starting point. A reset handed the record in [dbreset.Kept] returns
// the database to it; see [pgsnapshot].
func (w *PostgreSQLWriter) CaptureStartingPoint(ctx context.Context) (*pgsnapshot.Snapshot, error) {
	if w.db == nil {
		return nil, fmt.Errorf("no database connection")
	}
	start, err := pgsnapshot.Read(ctx, w.db)
	if err != nil {
		return nil, fmt.Errorf("record the dev database's starting point: %w", err)
	}
	return &start, nil
}

// returnToStartingPoint returns the database to kept.StartingPoint in one
// transaction, and refuses to commit a database that does not match it. On a
// server whose cleanup runs outside a transaction it runs on one session and
// refuses with what it ran already applied; see
// [postgresCleanupCapabilities.cleansOutsideTransaction].
//
// It drops a publication the run created and refuses any other
// database-scoped object the run created, as every realm cleanup does, a
// starting-point object the run dropped, which no statement can
// create again, and a setting the run changed that no statement restores,
// such as a column's type, or that the server refuses to restore, such as a
// view the run added a column to: committed, the next run would start from a
// different state without saying so. The checks on the starting point run
// again after the statements, since a CASCADE drop of something the run added
// can take a starting-point object that the run made depend on it.
func (w *PostgreSQLWriter) returnToStartingPoint(ctx context.Context, kept dbreset.Kept) error {
	return w.inCleanupSession(ctx, func(tx cleanupConn, capabilities postgresCleanupCapabilities) error {
		return w.returnToStartingPointOver(ctx, tx, kept, capabilities)
	})
}

// returnToStartingPointOver is [PostgreSQLWriter.returnToStartingPoint] over tx.
func (w *PostgreSQLWriter) returnToStartingPointOver(
	ctx context.Context,
	tx cleanupConn,
	kept dbreset.Kept,
	capabilities postgresCleanupCapabilities,
) error {
	if w.readsDatabaseArtifacts(capabilities) {
		if err := settleDatabaseScopedArtifacts(ctx, tx, kept); err != nil {
			return err
		}
	}
	start := *kept.StartingPoint
	current, err := pgsnapshot.Read(ctx, tx)
	if err != nil {
		return err
	}
	if err := refuseMissingStartingPoint(start, current); err != nil {
		return err
	}
	if renamed := pgsnapshot.Renamed(start, current); len(renamed) > 0 {
		return fmt.Errorf("%w: %s", errStartingPointChanged, strings.Join(renamed, ", "))
	}
	plan := pgsnapshot.Plan(start, current)
	for round := 1; ; round++ {
		refused, err := runStartingPointPlan(ctx, tx, plan)
		if err != nil {
			return err
		}
		after, err := pgsnapshot.Read(ctx, tx)
		if err != nil {
			return err
		}
		if err := refuseMissingStartingPoint(start, after); err != nil {
			return err
		}
		if changed := pgsnapshot.Changed(start, after); len(changed) > 0 {
			return refusedStartingPoint(changed, refused)
		}
		plan = pgsnapshot.Plan(start, after)
		if len(plan) == 0 {
			break
		}
		if round == startingPointRounds {
			return fmt.Errorf("the dev database still differs from its starting point after the reset: %s", plan[0].SQL)
		}
	}
	if w.readsDatabaseArtifacts(capabilities) {
		if err := verifyKeptDatabaseScopedArtifacts(ctx, tx, kept.Artifacts); err != nil {
			return err
		}
	}
	return nil
}

// startingPointRounds is how many times a reset plans and runs the statements
// that return a database to its starting point. The second round grants what
// the first took with something else: the privileges of a role that owned an
// object, once its owner is restored, and a privilege on a column, once the
// same one is revoked on the table. The third is a margin.
const startingPointRounds = 3

// runStartingPointPlan runs plan and returns the settings the server refused to
// restore, each with the reason it gave.
//
// Each restore runs under a savepoint where there is a transaction, so the
// others still run after a refusal and the caller can name every setting that
// is left. A later statement of another kind can fail because of a refused one,
// and the refusal is then the error.
func runStartingPointPlan(ctx context.Context, tx cleanupConn, plan []pgsnapshot.Statement) (refused map[string]string, err error) {
	refused = make(map[string]string)
	for _, statement := range plan {
		statementErr, controlErr := restoreInSavepoint(ctx, tx, statement)
		if controlErr != nil {
			return nil, errors.Join(statementErr, controlErr)
		}
		serverErr, answered := errors.AsType[*pgconn.PgError](statementErr)
		switch {
		case statementErr == nil:
		case answered && refusesStatement(serverErr) && statement.Restores != "":
			refused[statement.Restores] = serverErr.Error()
		case answered && refusesStatement(serverErr) && len(refused) > 0:
			return nil, refusedStartingPoint(slices.Sorted(maps.Keys(refused)), refused)
		default:
			return nil, fmt.Errorf("return the dev database to its starting point: %w\nSQL: %s", statementErr, statement.SQL)
		}
	}
	return refused, nil
}

// restoreInSavepoint runs statement, under a savepoint when it restores a
// setting inside a transaction.
func restoreInSavepoint(ctx context.Context, tx cleanupConn, statement pgsnapshot.Statement) (statementErr, controlErr error) {
	if transaction, ok := tx.(*sql.Tx); ok && statement.Restores != "" {
		return execInSavepoint(ctx, transaction, statement.SQL)
	}
	_, statementErr = tx.ExecContext(ctx, statement.SQL)
	return statementErr, nil
}

// refusesStatement reports whether the server refused a statement for what it
// says about the database's objects or rows, as opposed to a failure another
// attempt can get past, such as a lock timeout, a serialization failure or a
// lost connection.
func refusesStatement(serverErr *pgconn.PgError) bool {
	for _, class := range []string{
		"0A", // feature not supported
		"22", // data exception
		"23", // integrity constraint violation
		"2B", // dependent privilege descriptors still exist
		"42", // syntax error or access rule violation
	} {
		if strings.HasPrefix(serverErr.Code, class) {
			return true
		}
	}
	return false
}

// refusedStartingPoint is the refusal of a reset that leaves settings changed,
// each named with the reason the server gave, where it refused to restore one.
func refusedStartingPoint(settings []string, reasons map[string]string) error {
	named := make([]string, len(settings))
	for i, setting := range settings {
		named[i] = setting
		if reason := reasons[setting]; reason != "" {
			named[i] += " (" + reason + ")"
		}
	}
	return fmt.Errorf("%w: %s", errStartingPointChanged, strings.Join(named, ", "))
}

// errStartingPointGone is wrapped by a reset that found part of the starting
// point gone.
var errStartingPointGone = errors.New("the run dropped part of the dev database's starting point, which the reset cannot create again")

// errStartingPointChanged is wrapped by a reset that found a setting of the
// starting point changed, and no statement the server takes to change it back.
var errStartingPointChanged = errors.New("the run changed part of the dev database's starting point, which the reset cannot change back")

// refuseMissingStartingPoint refuses current when it lacks an object or a
// column start holds.
func refuseMissingStartingPoint(start, current pgsnapshot.Snapshot) error {
	missing := pgsnapshot.Missing(start, current)
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", errStartingPointGone, strings.Join(missing, ", "))
}
