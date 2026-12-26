//go:build integration

package migrator_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/migration/migrator"
)

// The server can close the session of a migration while the transaction of the
// file is open on it: an operator ends the session, or an error of the file is
// fatal to it. The run has to return, because it holds the migration lock while
// it waits, and the server rolled the transaction back, so the corrected file
// runs again.

// lostSessions are statements after which the server closes the session, and the
// transaction mode the file runs in.
var lostSessions = []struct {
	name      string
	engine    repeatableEngine
	mode      migrator.MigrationTxMode
	statement string
}{
	{name: "a fatal error", engine: repeatableSQLServer, mode: migrator.MigrationTxModeFile, statement: "RAISERROR('fatal', 20, 1) WITH LOG;"},
	{name: "a fatal error", engine: repeatableSQLServer, mode: migrator.MigrationTxModeAll, statement: "RAISERROR('fatal', 20, 1) WITH LOG;"},
	{name: "a terminated session", engine: repeatablePostgres, mode: migrator.MigrationTxModeFile, statement: "SELECT pg_terminate_backend(pg_backend_pid());"},
	{name: "a terminated session", engine: repeatablePostgres, mode: migrator.MigrationTxModeAll, statement: "SELECT pg_terminate_backend(pg_backend_pid());"},
	{
		name: "a canceled session", engine: repeatableCockroachDB, mode: migrator.MigrationTxModeFile,
		statement: "SELECT * FROM [CANCEL SESSIONS (SELECT session_id FROM [SHOW session_id])];",
	},
	{name: "a killed session", engine: repeatableMySQL, mode: migrator.MigrationTxModeFile, statement: "KILL CONNECTION_ID();"},
	{name: "a killed session", engine: repeatableMariaDB, mode: migrator.MigrationTxModeFile, statement: "KILL CONNECTION_ID();"},
}

// returnsInTime is what run returns, and it fails the test when run does not
// return: a canceled context does not end a call that waits for a lock.
func returnsInTime(c *qt.C, run func() error) error {
	c.Helper()
	done := make(chan error, 1)
	go func() { done <- run() }()
	select {
	case err := <-done:
		return err
	case <-time.After(time.Minute):
		c.Fatal("the migration did not return after the server closed its session")
		return nil
	}
}

func TestMigrateUpReturnsAfterItsSessionIsClosedLive(t *testing.T) {
	for _, test := range lostSessions {
		t.Run(test.engine.name+"/"+test.name+"/"+string(test.mode), func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, test.engine)
			r.exec(c, procedureFixture[test.engine.dialect]...)
			options := migrator.MigrateUpOptions{AllowDirty: true}
			closed := r.migrator(c, oneStatementMigration("INSERT INTO ledger VALUES (1);\n", test.statement+"\nINSERT INTO ledger VALUES (10);\n")).
				WithTransactionMode(test.mode)
			c.Assert(returnsInTime(c, func() error { return closed.MigrateUpWithOptions(c.Context(), options) }), qt.IsNotNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(0))
			corrected := r.migrator(c, oneStatementMigration("INSERT INTO ledger VALUES (1);\n", "INSERT INTO ledger VALUES (10);\n")).
				WithTransactionMode(test.mode)

			err := returnsInTime(c, func() error { return corrected.MigrateUpWithOptions(c.Context(), options) })

			c.Assert(err, qt.IsNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
		})
	}
}

func TestMigrateDownReturnsAfterItsSessionIsClosedLive(t *testing.T) {
	for _, test := range lostSessions {
		t.Run(test.engine.name+"/"+test.name+"/"+string(test.mode), func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, test.engine)
			r.exec(c, procedureFixture[test.engine.dialect]...)
			mig := r.migrator(c, fstest.MapFS{
				"0000000001_rows.up.sql":   {Data: []byte("INSERT INTO ledger VALUES (1);\n")},
				"0000000001_rows.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount = 1;\n" + test.statement + "\n")},
			}).WithTransactionMode(test.mode)
			c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)

			failure := returnsInTime(c, func() error { return mig.MigrateDown(c.Context()) })

			c.Assert(failure, qt.IsNotNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(1))
			revisions, err := mig.GetRevisions(c.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(revisions, qt.HasLen, 1)
			c.Assert(revisions[0].Direction, qt.Equals, migrator.MigrationDirectionDown)
			c.Assert(revisions[0].RollbackLeftUnknown(), qt.IsFalse, qt.Commentf("%s", revisions[0].Error))
		})
	}
}

// killWaitingSession ends the session of r's database that runs a WAITFOR, from
// another session.
func killWaitingSession(c *qt.C, r *repeatableEngineTarget) {
	c.Helper()
	var session int
	for deadline := time.Now().Add(30 * time.Second); session == 0 && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		err := r.conn.QueryRowContext(c.Context(),
			"SELECT COALESCE(MAX(session_id), 0) FROM sys.dm_exec_requests WHERE command = 'WAITFOR' AND database_id = DB_ID()").Scan(&session)
		c.Assert(err, qt.IsNil)
	}
	c.Assert(session, qt.Not(qt.Equals), 0, qt.Commentf("no session of the migration waits"))
	r.exec(c, fmt.Sprintf("KILL %d", session))
}

// The run learns of a KILL from the statement that was running.
func TestMigrateUpReturnsAfterItsSessionIsKilledLive(t *testing.T) {
	for _, mode := range []migrator.MigrationTxMode{migrator.MigrationTxModeFile, migrator.MigrationTxModeAll} {
		t.Run(string(mode), func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
			r.exec(c, procedureFixture["sqlserver"]...)
			options := migrator.MigrateUpOptions{AllowDirty: true}
			killed := r.migrator(c, oneStatementMigration("INSERT INTO ledger VALUES (1);\nGO\n",
				"WAITFOR DELAY '00:00:50';\nGO\nINSERT INTO ledger VALUES (10);\nGO\n")).WithTransactionMode(mode)
			ended := make(chan error, 1)
			go func() { ended <- killed.MigrateUpWithOptions(c.Context(), options) }()
			killWaitingSession(c, r)

			failure := returnsInTime(c, func() error { return <-ended })

			c.Assert(failure, qt.IsNotNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(0))
			corrected := r.migrator(c, oneStatementMigration("INSERT INTO ledger VALUES (1);\n", "INSERT INTO ledger VALUES (10);\n")).WithTransactionMode(mode)
			c.Assert(returnsInTime(c, func() error { return corrected.MigrateUpWithOptions(c.Context(), options) }), qt.IsNil)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(11))
		})
	}
}

// A session can also end between the last statement of the file and the record of
// it. No statement of the file failed then, so the run still asks the session
// about the transaction.
func TestMigrateUpReturnsAfterItsSessionIsKilledBeforeTheRecordLive(t *testing.T) {
	for _, mode := range []migrator.MigrationTxMode{migrator.MigrationTxModeFile, migrator.MigrationTxModeAll} {
		t.Run(string(mode), func(t *testing.T) {
			c := qt.New(t)
			r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
			r.exec(c, procedureFixture["sqlserver"]...)
			options := migrator.MigrateUpOptions{AllowDirty: true}
			files := oneStatementMigration("", "INSERT INTO ledger VALUES (@@SPID);\n")
			killSession := func(ctx context.Context, _ migrator.StatementEvent) error {
				var session int
				err := r.conn.QueryRowContext(ctx, "SELECT MAX(amount) FROM ledger WITH (NOLOCK)").Scan(&session)
				_, killed := r.conn.ExecContext(ctx, fmt.Sprintf("KILL %d", session))
				return errors.Join(err, killed)
			}
			killed := r.migrator(c, files, migrator.WithStatementObserver(migrator.StatementObserverFunc(killSession))).WithTransactionMode(mode)

			failure := returnsInTime(c, func() error { return killed.MigrateUpWithOptions(c.Context(), options) })

			c.Assert(failure, qt.ErrorMatches, `(?s).*(record|commit).*`)
			c.Assert(failure, qt.Not(qt.ErrorMatches), `(?s).*failed to observe.*`)
			c.Assert(r.ledgerTotal(c), qt.Equals, int64(0))
			retried := r.migrator(c, files).WithTransactionMode(mode)
			c.Assert(returnsInTime(c, func() error { return retried.MigrateUpWithOptions(c.Context(), options) }), qt.IsNil)
			c.Assert(r.ledgerTotal(c), qt.Not(qt.Equals), int64(0))
		})
	}
}

func TestMigrateDownReturnsAfterItsSessionIsKilledLive(t *testing.T) {
	c := qt.New(t)
	r := newRepeatableEngineTarget(c, t, repeatableSQLServer)
	r.exec(c, procedureFixture["sqlserver"]...)
	mig := r.migrator(c, fstest.MapFS{
		"0000000001_rows.up.sql":   {Data: []byte("INSERT INTO ledger VALUES (1);\n")},
		"0000000001_rows.down.sql": {Data: []byte("DELETE FROM ledger WHERE amount = 1;\nGO\nWAITFOR DELAY '00:00:50';\nGO\n")},
	})
	c.Assert(mig.MigrateUp(c.Context()), qt.IsNil)
	ended := make(chan error, 1)
	go func() { ended <- mig.MigrateDown(c.Context()) }()
	killWaitingSession(c, r)

	failure := returnsInTime(c, func() error { return <-ended })

	c.Assert(failure, qt.IsNotNil)
	c.Assert(r.ledgerTotal(c), qt.Equals, int64(1))
}
