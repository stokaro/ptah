package migrator

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/internal/migratorext"
	"ptah.run/internal/txcontrol"
)

// witness is the engine's [migratorext.TransactionWitness], or nil where the
// server does not commit a migration's transaction on its own. Everywhere else
// a body that ran inside one transaction either survives whole or leaves
// nothing behind, so "did the rollback undo this statement?" has a single
// answer for the whole file. Where there is a witness the answer differs
// statement by statement, and a resume that assumes otherwise either repeats
// committed SQL or skips SQL that never ran.
func (m *Migrator) witness() migratorext.TransactionWitness {
	return m.services().Witness
}

// witnessIn is [Migrator.witness] for a body that runs in txMode, and nil for
// one that the migrator gives no transaction of its own: the progress record
// is the witness in a file's transaction alone.
func (m *Migrator) witnessIn(txMode MigrationTxMode) migratorext.TransactionWitness {
	if txMode != MigrationTxModeFile {
		return nil
	}
	return m.witness()
}

// witnessBody is migration's body in direction as the engine's witness reads
// it.
func (m *Migrator) witnessBody(migration *Migration, direction MigrationDirection) migratorext.WitnessBody {
	dialect := m.connectionDialect()
	return migratorext.WitnessBody{
		Version:             m.versionText(migration.Version),
		Statements:          splitSQLStatementsForConnection(m.conn, migrationSQLForDirection(migration, direction)),
		ControlsTransaction: func(statement string) bool { return txcontrol.Controls(statement, dialect) },
		Record:              m.metadataTable(m.migrationsTableName()),
		ServerVersion:       m.conn.Info().Version,
	}
}

// validateTransactionalProgressSQL refuses a body whose effects the engine's
// witness cannot follow: one Ptah does not hold as SQL, one a statement
// interceptor would run a part of, and one the witness refuses for its text.
func (m *Migrator) validateTransactionalProgressSQL(
	migration *Migration,
	direction MigrationDirection,
) error {
	witness := m.witness()
	if witness == nil {
		return nil
	}
	if !migration.hasSQLExecutor(direction) {
		return fmt.Errorf(
			"migration %d cannot run an opaque %s function in tx-mode file on a MySQL-family database; "+
				"use a SQL-backed migration or tx-mode none",
			m.versionText(migration.Version),
			direction,
		)
	}
	body := m.witnessBody(migration, direction)
	if err := m.refuseInterceptedStatements(migration, direction, body.Statements); err != nil {
		return err
	}
	return witness.RefuseBody(body)
}

// requireTransactionalRecord refuses a revision table the engine's witness
// cannot be kept in.
func (m *Migrator) requireTransactionalRecord(ctx context.Context) error {
	witness := m.witness()
	if witness == nil {
		return nil
	}
	return witness.RequireRecord(ctx, m.conn, m.metadataTable(m.migrationsTableName()))
}

// refuseShadowedRecord refuses a pinned session in which another table answers
// to the revision table's name. The session is discarded after the refusal.
func (m *Migrator) refuseShadowedRecord(ctx context.Context) error {
	witness := m.witness()
	if witness == nil {
		return nil
	}
	return witness.RefuseShadow(ctx, m.conn, m.metadataTable(m.migrationsTableName()))
}

// TransactionalTargetError reports that a MySQL or MariaDB database holds
// something a migration in transaction mode file cannot run beside, because
// Ptah cannot tie its effect to the migration's transaction: a session
// sql_mode that changes how statements parse, a default storage engine or a
// table that is not InnoDB, a view, a triggered table or a routine a statement
// names, or an account the catalog hides triggers from. The migrator returns
// it, possibly wrapped, before the migration's first statement, so the
// migration has not run. A migration in transaction mode none is not asked
// for any of it.
//
// A failure to read the session or the catalog is not this error: it is
// returned as it is, and says nothing about what the database holds.
type TransactionalTargetError struct {
	reason string
}

// Error returns the reason the database refuses transaction mode file.
func (e *TransactionalTargetError) Error() string {
	return e.reason
}

// requireTransactionalTarget asks, before the first statement of migration's
// body in direction, what the engine's witness needs of the database it runs
// on. It changes nothing. What the database holds is refused with a
// [TransactionalTargetError], and a failure to read it is returned as it is.
func (m *Migrator) requireTransactionalTarget(ctx context.Context, migration *Migration, direction MigrationDirection) error {
	witness := m.witness()
	if witness == nil {
		return nil
	}
	err := witness.RequireTarget(ctx, m.conn, m.witnessBody(migration, direction))
	if refusal, refused := errors.AsType[*migratorext.TargetRefusal](err); refused {
		return &TransactionalTargetError{reason: refusal.Reason}
	}
	return err
}

func (m *Migration) hasSQLExecutor(direction MigrationDirection) bool {
	if direction == MigrationDirectionDown {
		return m.downSQLFunc != nil
	}
	return m.upSQLFunc != nil
}

func (m *Migration) interceptorFor(direction MigrationDirection) StatementInterceptor {
	if direction == MigrationDirectionDown {
		return m.downInterceptor
	}
	return m.upInterceptor
}

// refuseInterceptedStatements refuses a tx-mode file body on a MySQL-family
// database when its interceptor would take a statement over.
//
// The interceptor is the problem only when it acts. It executes through a tool
// of its own, outside the transaction Ptah opened, so a rollback cannot undo
// what it did and the witness would claim otherwise. An interceptor that would
// take nothing over leaves the body exactly as it would be without one.
//
// Refusing on the interceptor's presence instead made every migration on this
// family unrunnable in the default mode, including bodies with no ALTER in
// them, because `ptah migrations up` installs an online-DDL interceptor on
// every run whether or not anything routes through it (stokaro/ptah#3359).
//
// An interceptor that cannot answer is refused as before: a caller that does
// not know what it would do may not assume it does nothing.
func (m *Migrator) refuseInterceptedStatements(
	migration *Migration,
	direction MigrationDirection,
	statements []string,
) error {
	interceptor := migration.interceptorFor(direction)
	if interceptor == nil {
		return nil
	}
	claimer, answers := interceptor.(StatementClaimer)
	if !answers {
		return fmt.Errorf(
			"migration %d cannot run a statement interceptor for the %s direction in tx-mode file on a MySQL-family database; "+
				"an interceptor can execute SQL outside Ptah's transaction witness, so use tx-mode none",
			m.versionText(migration.Version),
			direction,
		)
	}
	directives, err := observedFileDirectives(m.conn, migrationSQLForDirection(migration, direction), statementExecutionHooks{interceptor: interceptor})
	if err != nil {
		return err
	}
	for i, statement := range statements {
		if !claimer.ClaimsStatement(m.conn, statement, directives) {
			continue
		}
		return fmt.Errorf(
			"migration %d cannot run tx-mode file statement %d because a statement interceptor would execute it "+
				"outside Ptah's transaction witness on a MySQL-family database; use tx-mode none for this migration",
			m.versionText(migration.Version),
			i+1,
		)
	}
	return nil
}
