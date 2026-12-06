package migrator

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/dbschema"
	"ptah.run/internal/sqliterebuild"
)

// ReplayUpRun replays migrations, in order, onto conn, a THROWAWAY dev
// database that holds none of them, as a run of `migrations up` in mode
// applies them, and returns the migration that failed. It answers whether
// that run applies the directory, where [Migration.UpForReplay] rebuilds the
// schema of applied history, which may have been applied in any mode.
//
// The run's own rules decide, read through the functions the run reads them
// through. Every refusal the run makes before its first statement is made
// first, over the whole list: a directive the mode refuses, such as one that
// names a mode under [MigrationTxModeAll], transaction control in a body Ptah
// runs, and a statement a transaction refuses in a body that runs in one, such
// as CREATE INDEX CONCURRENTLY beside another statement on PostgreSQL. Each
// migration then runs in the mode the run resolves for it from mode and its
// directive. A migration whose mode resolves to none runs with no transaction,
// so a statement that needs one, such as LOCK TABLE on PostgreSQL, is refused
// by the server. One whose mode resolves to file runs in a transaction of its
// own. Under [MigrationTxModeAll] every migration runs in one transaction,
// committed after the last. In every mode the session settings a migration
// changed are set back before the next one runs, as the run sets them back,
// such as SQLite's legacy_alter_table. A migration of
// a directory loaded with [WithOwnTransactions] that opens its own
// transactions runs in them. On a MySQL-family database a migration in mode
// file is first asked what the run's transaction witness asks of the database.
//
// When the server refuses a statement for running inside a transaction, such
// as an enum value used in the transaction that added it, the error says how
// to run the migration without one.
//
// Every body runs on one database session, as the run runs them: conn's own
// when it is pinned to one, and one pinned for the call otherwise.
//
// A refusal before the first statement returns a nil migration. A failure
// leaves on conn what the run leaves: the migrations before it that
// committed, and nothing of a transaction that rolled back. An empty mode
// selects [MigrationTxModeFile], as [Migrator.WithTransactionMode] does. The
// inputs a statement reads are approved before the first statement runs, as
// [Migration.UpForReplay] approves them.
func ReplayUpRun(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	mode MigrationTxMode,
	migrations []*Migration,
) (*Migration, error) {
	if conn == nil {
		return nil, errors.New("replay migrations: nil database connection")
	}
	var failed *Migration
	err := conn.WithSessionOrCurrent(ctx, func(session *dbschema.DatabaseConnection) error {
		var err error
		failed, err = replayUpRunOnSession(ctx, session, mode, migrations)
		return err
	})
	return failed, err
}

// replayUpRunOnSession is [ReplayUpRun] on session, a pinned session.
func replayUpRunOnSession(
	ctx context.Context,
	session *dbschema.DatabaseConnection,
	mode MigrationTxMode,
	migrations []*Migration,
) (*Migration, error) {
	run := NewMigrator(session, NewRegisteredMigrationProvider(migrations...)).WithTransactionMode(mode)
	if err := run.validateUpTransactionMode(ctx, migrations); err != nil {
		return nil, err
	}
	ctx, _, err := prepareInputs(ctx, session, migrations, MigrationDirectionUp)
	if err != nil {
		return nil, err
	}
	if run.txMode == MigrationTxModeAll {
		return run.replayUpInOneTransaction(ctx, migrations)
	}
	for _, migration := range migrations {
		if err := run.replayUpInItsMode(ctx, migration); err != nil {
			return migration, err
		}
	}
	return nil, nil
}

// replayUpInItsMode runs migration's up body on the replay's connection in the
// mode the run resolves for it, outside tx-mode all; see [ReplayUpRun].
func (m *Migrator) replayUpInItsMode(ctx context.Context, migration *Migration) error {
	mode, err := m.resolveUpMigrationTxMode(migration)
	if err != nil {
		return err
	}
	own, err := m.ownTransactionMode(migration, mode, MigrationDirectionUp)
	if err != nil {
		return err
	}
	if usesTransactionalProgressWitness(m.connectionDialect(), own.mode) {
		if err := m.requireTransactionalTarget(ctx, migration); err != nil {
			return err
		}
	}
	// Outside a transaction of the run's, the run gives the session back the
	// settings the body changed, as a transaction's end gives them back, so a
	// setting one file leaves does not change how the next one runs.
	switch {
	case !own.blocks.Empty():
		return errors.Join(
			migration.replayOwnTransactionRun(ctx, m.conn, own),
			resetSessionSettings(ctx, m.conn.Writer()),
		)
	case own.mode == MigrationTxModeNone:
		return errors.Join(
			migration.executeUp(ctx, m.conn, migrationExecutionNoTransaction),
			resetSessionSettings(ctx, m.conn.Writer()),
		)
	}
	err = migration.replayInExecutionMode(ctx, m.conn, migrationExecutionTransactional,
		func(ctx context.Context, conn *dbschema.DatabaseConnection) error {
			return migration.executeUp(ctx, conn, migrationExecutionTransactional)
		})
	if err == nil || !refusedForATransaction(m.conn, err) {
		return err
	}
	return fmt.Errorf("tx-mode %s runs migration %d in a transaction, which refuses it; run it in tx-mode none, "+
		"or give the file the directive `-- atlas:txmode none`: %w", own.mode, migration.versionText(), err)
}

// replayUpInOneTransaction runs the up body of every migration on the
// replay's connection in one transaction, as tx-mode all runs them, and sets
// back the session settings each changed before the next one runs; see
// [ReplayUpRun].
func (m *Migrator) replayUpInOneTransaction(ctx context.Context, migrations []*Migration) (*Migration, error) {
	if len(migrations) == 0 {
		return nil, nil
	}
	tx, err := sqliterebuild.BeginTransactionForAnySQL(ctx, m.conn, upSQLTexts(migrations))
	if err != nil {
		return nil, fmt.Errorf("failed to begin tx-mode all transaction: %w", err)
	}
	txConn := m.conn.WithExecutor(tx)
	for _, migration := range migrations {
		err := migration.executeUp(ctx, txConn, migrationExecutionTransactional)
		if err == nil {
			err = resetSessionSettings(ctx, tx)
		}
		if err == nil {
			continue
		}
		if refusedForATransaction(m.conn, err) {
			err = fmt.Errorf("tx-mode all runs migration %d in the transaction that holds every migration, which "+
				"refuses it; run the directory in tx-mode file or none: %w", migration.versionText(), err)
		}
		if rollbackErr := tx.Rollback(); rollbackErr != nil {
			err = errors.Join(err, fmt.Errorf("failed to roll back tx-mode all transaction: %w", rollbackErr))
		}
		return migration, err
	}
	if err := tx.Commit(); err != nil {
		return migrations[len(migrations)-1], fmt.Errorf("failed to commit tx-mode all transaction: %w", err)
	}
	return nil, nil
}
