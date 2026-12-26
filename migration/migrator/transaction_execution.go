package migrator

import (
	"context"
	"fmt"
	"time"

	"ptah.run/dbschema"
	"ptah.run/internal/sqliterebuild"
	"ptah.run/migration/migrationfile"
)

// transactionMigration supplies the direction-specific operations. Execution,
// timeout cleanup, verification, revision writes, and commit share one ordering
// so apply and rollback cannot diverge in how they preserve uncertain outcomes.
type transactionMigration struct {
	direction     MigrationDirection
	timeouts      migrationfile.Timeouts
	execute       func(context.Context, *dbschema.DatabaseConnection, migrationExecutionMode) error
	verify        func(*Migrator, context.Context, *dbschema.DatabaseConnection, *Migration) error
	record        func(context.Context, *dbschema.DatabaseConnection) error
	bodyFailure   string
	verifyFailure string
	recordFailure string
	success       string
}

func (m *Migrator) runTransactionalMigration(ctx context.Context, migration *Migration, startedAt time.Time, run transactionMigration) error {
	scoped := *m
	sqlText := migrationSQLForDirection(migration, run.direction)
	fail := func(err error, prefix string) error {
		return m.failMigrationWithDirtyStateWithMode(ctx, migration, startedAt, err, prefix, MigrationTxModeFile, run.direction)
	}
	// Preconditions read committed state before this transaction starts. They
	// must not query the pool while a single-connection transaction owns it.
	body := m.bodyConnection()
	tx, err := sqliterebuild.BeginTransactionForSQL(ctx, body, sqlText)
	if err != nil {
		return fail(err, fmt.Sprintf("failed to begin transaction for migration %d", m.versionText(migration.Version)))
	}
	txConn := body.WithExecutor(tx)
	transaction, markErr := m.markTransaction(ctx, body, txConn)
	rollback := func(err error, prefix string, stage bodyStage) error {
		evidence := m.rollbackEvidence(ctx, transaction, err, sqlText, stage)
		failure := migrationFailureAfterRollback(migration.Version, err, tx.Rollback(), tx)
		return fail(m.withRollbackSurvivors(ctx, failure, evidence), prefix)
	}
	if markErr != nil {
		return rollback(markErr, fmt.Sprintf("failed to begin transaction for migration %d", m.versionText(migration.Version)), bodyNotStarted)
	}
	restoreTimeouts, err := m.applyTimeoutsWithRestore(ctx, txConn, run.timeouts, timeoutScopeTransaction)
	if err != nil {
		return rollback(err, fmt.Sprintf("failed to apply timeouts for migration %d", m.versionText(migration.Version)), bodyNotStarted)
	}
	// The lock that lasts until this transaction ends is taken before the
	// body's first statement, and the value-loss checks read the rows again
	// under it; see [holdInTransaction].
	held, err := holdInTransaction(ctx, tx, txConn)
	if err != nil {
		err = m.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, err)
		return rollback(err, "", bodyNotStarted)
	}
	executionCtx := scoped.withTransactionalProgressRecorder(held, txConn, migration, startedAt, run.direction)
	executionCtx = scoped.withPostgresIndexObservation(executionCtx, txConn)
	executionCtx = withStatementBound(executionCtx, txConn, run.timeouts)
	executionCtx = m.withTransactionWatch(executionCtx, transaction, sqlText)
	if err := run.execute(executionCtx, txConn, migrationExecutionTransactional); err != nil {
		err = m.restoreTimeoutsAfterFailure(ctx, migration.Version, restoreTimeouts, err)
		return rollback(err, fmt.Sprintf("%s %d", run.bodyFailure, m.versionText(migration.Version)), bodyStopped)
	}
	if err := m.restoreTimeouts(ctx, migration.Version, restoreTimeouts); err != nil {
		return rollback(err, "", bodyFinished)
	}
	if err := run.verify(&scoped, ctx, txConn, migration); err != nil {
		return rollback(err, fmt.Sprintf("%s %d", run.verifyFailure, m.versionText(migration.Version)), bodyFinished)
	}
	if err := run.record(ctx, txConn); err != nil {
		return rollback(err, fmt.Sprintf("%s %d", run.recordFailure, m.versionText(migration.Version)), bodyFinished)
	}
	// Read ahead of the commit: a failed commit ends the transaction, and the
	// session then reads the same as one the server ended before a schema
	// statement.
	evidence := m.rollbackEvidence(ctx, transaction, nil, sqlText, bodyFinished)
	if err := m.commitMigrationTransaction(tx, migration.body(run.direction)); err != nil {
		failure := migrationFailureAfterCommit(migration.Version, err, tx)
		return fail(m.withRollbackSurvivors(ctx, failure, evidence), fmt.Sprintf("failed to commit transaction for migration %d", m.versionText(migration.Version)))
	}
	m.logger.Info(run.success, "version", m.logVersion(migration.Version), "description", migration.Description)
	return nil
}
