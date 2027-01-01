//go:build integration

package migrator_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dblock"
	pglock "ptah.run/internal/dblockext/postgres"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/migrator"
)

// lostLockName is the migration lock these tests take, so no other test's
// run waits on it or ends its session.
const lostLockName = "ptah_lost_lock_live"

// lostLock says how one engine shows, ends and takes the lock of a run.
type lostLock struct {
	// dialect is what the lost-lock error names.
	dialect string
	// sleep runs long enough for the lock's session to be ended under it.
	sleep string
	// holder answers the session holding the lock, given holderArg, in the
	// form kill names it.
	holder    string
	holderArg any
	// running answers how many sessions run the sleep, given runningArg.
	running    string
	runningArg any
	// kill ends the session it is given.
	kill string
	// tryLock takes the lock from another session without waiting, given
	// lockArg, and answers whether it did.
	tryLock string
	lockArg any
	// exists answers whether the table named by its argument exists.
	exists string
}

// lostLockRun is what one run did when its lock's session ended.
type lostLockRun struct {
	// taken is 1 when another session got the lock after its holder ended, and
	// ended names that holder.
	taken int64
	ended string
	err   error
	// lasted is the time of the run alone, without the wait for the lock.
	lasted time.Duration
	// after is how many tables the statement behind the running one created.
	after int64
}

// The names of the tables a run of these tests writes.
const lostLockAfter, lostLockRevisions = "ptah_lost_lock_after", "ptah_lost_lock_revisions"

// runUntilItsLockIsLost starts a run of two statements over conn, ends the
// session that holds its lock while the first one runs, takes the lock from
// another session, and waits for the run to end. watcher ends the session and
// reads what the server knows about the others; taker takes the lock.
func runUntilItsLockIsLost(c *qt.C, lock lostLock, conn, watcher, taker *dbschema.DatabaseConnection) lostLockRun {
	c.Helper()
	m, err := migrator.NewFSMigrator(conn, fstest.MapFS{
		"0000000001_sleep.up.sql":   {Data: []byte(lock.sleep + "\nCREATE TABLE " + lostLockAfter + " (id INT);\n")},
		"0000000001_sleep.down.sql": {Data: []byte("DROP TABLE " + lostLockAfter + ";\n")},
	})
	c.Assert(err, qt.IsNil)
	m = m.WithMigrationsTable("", lostLockRevisions).WithMigrationLockName(lostLockName)

	ctx, cancel := context.WithCancel(c.Context())
	var run lostLockRun
	var running sync.WaitGroup
	running.Go(func() {
		started := time.Now()
		run.err = m.MigrateUp(ctx)
		run.lasted = time.Since(started)
	})
	// A test that fails on the way ends its run too: the sleep and the lock
	// would outlive it and hold up the next test.
	c.Cleanup(func() {
		cancel()
		running.Wait()
	})
	// The holder is read once the statement runs. A run can take a lock before
	// that and give it back, and the session read then is not the one that
	// holds the lock under the statement.
	waitForStatement(c, watcher, lock.running, lock.runningArg)
	holder := lockHolder(c, watcher, lock.holder, lock.holderArg)
	_, err = watcher.ExecContext(c.Context(), fmt.Sprintf(lock.kill, holder))
	c.Assert(err, qt.IsNil)
	taken := takeLock(c, taker, lock.tryLock, lock.lockArg)
	running.Wait()
	run.taken, run.ended = taken, holder
	run.after = scalarInt(c, taker, lock.exists, lostLockAfter)
	return run
}

// assertStoppedByTheLostLock holds run to what the documentation of a
// migration run promises: another session got the lock, the run failed with
// the lost lock as its reason, the statement after the running one did not run,
// and the record names the statement the run stopped in. The loss canceled that
// statement, so the server gave no answer.
func assertStoppedByTheLostLock(c *qt.C, lock lostLock, run lostLockRun) {
	c.Helper()
	c.Assert(run.taken, qt.Equals, int64(1), qt.Commentf("the session %s was ended, and the run ended after %s with %v", run.ended, run.lasted, run.err))
	c.Assert(dblock.IsLost(run.err), qt.IsTrue, qt.Commentf("error: %v", run.err))
	c.Assert(run.err, qt.ErrorMatches, `(?s)migration lock for migrate up: advisory lock "`+lostLockName+`" on `+
		lock.dialect+` was lost while it was held.*`)
	c.Assert(run.after, qt.Equals, int64(0))
	c.Assert(migrator.NewRunResult(migrator.RunEvidence{Err: run.err}).Failure, qt.DeepEquals, &migrator.RunFailure{
		Version: 1, VersionKey: "1", Statement: 1, Statements: 2,
	}, qt.Commentf("error: %v", run.err))
}

// A migration run holds its lock on a session of its own and runs its
// statements over the pool. The server releases a session lock when the
// session ends -- pg_terminate_backend on PostgreSQL, KILL on MySQL and SQL
// Server -- and another runner may take it at once, so the run stops there: the
// statement in flight is canceled, nothing after it runs, and the run reports
// the lost lock. A second session takes the lock while the first run is still
// in its sleep, which is the overlap the stop keeps short.
//
// The run learns of the loss from a ping of the lock's session, which each
// driver sends its own way, so each engine with a driver of its own has a row.
func TestMigrator_StopsWhenItsLockSessionEnds(t *testing.T) {
	postgres := lostLock{
		sleep:     "SELECT pg_sleep(20);",
		holder:    "SELECT pid::text FROM pg_locks WHERE locktype = 'advisory' AND granted AND objid::bigint = $1",
		holderArg: pglock.Key(lostLockName),
		running:   "SELECT COUNT(*) FROM pg_stat_activity WHERE state = 'active' AND starts_with(query, $1)", runningArg: "SELECT pg_sleep(20)",
		kill:    "SELECT pg_terminate_backend(%s)",
		tryLock: "SELECT pg_try_advisory_lock($1)::int", lockArg: pglock.Key(lostLockName),
		exists: "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1",
	}
	mysql := lostLock{
		sleep:  "SELECT SLEEP(20);",
		holder: "SELECT CAST(IS_USED_LOCK(?) AS CHAR)", holderArg: lostLockName,
		running: "SELECT COUNT(*) FROM information_schema.processlist WHERE info LIKE CONCAT(?, '%')", runningArg: "SELECT SLEEP(20)",
		kill:    "KILL %s",
		tryLock: "SELECT GET_LOCK(?, 0)", lockArg: lostLockName,
		exists: "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?",
	}
	// YugabyteDB lists an advisory lock without the process that holds it, and
	// names the transaction the session holds it in. pg_stat_activity has the
	// same transaction beside the process.
	yugabytedb := postgres
	yugabytedb.holder = "SELECT a.pid::text FROM pg_locks l JOIN pg_stat_activity a ON a.yb_backend_xid::text = l.ybdetails->>'transactionid' " +
		"WHERE l.locktype = 'advisory' AND l.granted AND l.objid::bigint = $1"
	sqlserver := lostLock{
		sleep: "WAITFOR DELAY '00:00:20';",
		holder: "SELECT CAST(request_session_id AS VARCHAR(20)) FROM sys.dm_tran_locks " +
			"WHERE resource_type = 'APPLICATION' AND request_status = 'GRANT' AND CHARINDEX('[' + @p1 + ']', resource_description) > 0",
		holderArg:  lostLockName,
		running:    "SELECT COUNT(*) FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t WHERE CHARINDEX(@p1, t.text) = 1",
		runningArg: "WAITFOR DELAY '00:00:20'",
		kill:       "KILL %s",
		tryLock: "DECLARE @got INT; EXEC @got = sys.sp_getapplock @Resource = @p1, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 0; " +
			"SELECT CASE WHEN @got >= 0 THEN 1 ELSE 0 END",
		lockArg: lostLockName,
		exists:  "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = SCHEMA_NAME() AND table_name = @p1",
	}
	for _, test := range []struct {
		dialect string
		engine  dbtarget.Engine
		lock    lostLock
	}{
		{dialect: "postgres", engine: dbtarget.PostgreSQL, lock: postgres},
		{dialect: "yugabytedb", engine: dbtarget.YugabyteDB, lock: yugabytedb},
		{dialect: "mysql", engine: dbtarget.MySQL, lock: mysql},
		{dialect: "mariadb", engine: dbtarget.MariaDB, lock: mysql},
		{dialect: "sqlserver", engine: dbtarget.SQLServer, lock: sqlserver},
	} {
		t.Run(test.dialect, func(t *testing.T) {
			c := qt.New(t)
			url := dbtarget.URL(c, test.engine)
			conn := connectLostLock(c, url)
			witness := connectLostLock(c, url)
			tables := []string{lostLockAfter, lostLockRevisions, lostLockRevisions + "_log"}
			dropLostLockTables(c, conn, tables...)
			c.Cleanup(func() { dropLostLockTables(c, conn, tables...) })
			lock := test.lock
			lock.dialect = test.dialect

			run := runUntilItsLockIsLost(c, lock, conn, witness, witness)

			assertStoppedByTheLostLock(c, lock, run)
			c.Assert(run.lasted < 15*time.Second, qt.IsTrue, qt.Commentf("the run went on for %s", run.lasted))
		})
	}
}

// Oracle has no named lock an ordinary account may take, so the lock is a row
// lock, which ends with its transaction as well as with its session. ALTER
// SYSTEM KILL SESSION from the administrative account ends the session, the
// server rolls its transaction back, and another session locks the row. Oracle
// finishes a call whose caller stopped waiting, so the run ends with the sleep
// and not before it, and the statement after it still does not run.
func TestMigrator_StopsWhenItsOracleLockSessionEnds(t *testing.T) {
	c := qt.New(t)
	target := newOracleLockTarget(c)
	owner := strings.ToUpper(target.account)
	lock := lostLock{
		dialect: "oracle",
		sleep:   "BEGIN\n\tDBMS_SESSION.SLEEP(10);\nEND;\n/",
		holder: "SELECT s.sid || ',' || s.serial# FROM v$locked_object l JOIN dba_objects o ON o.object_id = l.object_id " +
			"JOIN v$session s ON s.sid = l.session_id WHERE o.owner = :1 AND o.object_name = 'PTAH_LOCKS'",
		holderArg: owner,
		running:   "SELECT COUNT(*) FROM v$session WHERE username = :1 AND event = 'PL/SQL lock timer'", runningArg: owner,
		kill: "ALTER SYSTEM KILL SESSION '%s' IMMEDIATE",
		tryLock: "WITH FUNCTION took(wanted VARCHAR2) RETURN NUMBER IS\n" +
			"\tPRAGMA AUTONOMOUS_TRANSACTION;\n\theld VARCHAR2(1000);\n\tbusy EXCEPTION;\n\tPRAGMA EXCEPTION_INIT(busy, -54);\n" +
			"BEGIN\n\tSELECT name INTO held FROM ptah_locks WHERE name = wanted FOR UPDATE NOWAIT;\n\tROLLBACK;\n\tRETURN 1;\n" +
			"EXCEPTION WHEN busy THEN RETURN 0;\nEND;\nSELECT took(:1) FROM dual",
		lockArg: lostLockName,
		exists:  "SELECT COUNT(*) FROM user_tables WHERE table_name = UPPER(:1)",
	}

	run := runUntilItsLockIsLost(c, lock, connectOracleLock(c, target.url), target.admin, target.conn)

	assertStoppedByTheLostLock(c, lock, run)
}

// connectLostLock opens a connection the test closes.
func connectLostLock(c *qt.C, url string) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

// dropLostLockTables drops what a run of the test may have left behind.
func dropLostLockTables(c *qt.C, conn *dbschema.DatabaseConnection, tables ...string) {
	c.Helper()
	for _, table := range tables {
		_, err := conn.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+table)
		c.Assert(err, qt.IsNil)
	}
}

// lockHolder waits until a session holds the lock, and returns its id.
func lockHolder(c *qt.C, conn *dbschema.DatabaseConnection, query string, arg any) string {
	c.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var holder sql.NullString
	for time.Now().Before(deadline) {
		err := conn.QueryRowContext(c.Context(), query, arg).Scan(&holder)
		if err == nil && holder.Valid {
			return holder.String
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.Fatalf("no session took the lock within ten seconds")
	return ""
}

// takeLock asks for the lock until it is granted or a minute passes, and returns
// the last answer.
//
// KILL and pg_terminate_backend return once the server has been told to end
// the session, and the session gives its locks back when it has ended, a moment
// later. In CI on MySQL 26.7, GET_LOCK(name, 0) straight after KILL once
// answered 0. A lock nobody gives back is still not granted, so the answer is
// still 0 when the minute is up.
func takeLock(c *qt.C, conn *dbschema.DatabaseConnection, query string, arg any) int64 {
	c.Helper()
	deadline := time.Now().Add(time.Minute)
	var taken int64
	for time.Now().Before(deadline) {
		taken = scalarInt(c, conn, query, arg)
		if taken == 1 {
			return taken
		}
		time.Sleep(50 * time.Millisecond)
	}
	return taken
}

// scalarInt reads one integer.
func scalarInt(c *qt.C, conn *dbschema.DatabaseConnection, query string, args ...any) int64 {
	c.Helper()
	var value int64
	c.Assert(conn.QueryRowContext(c.Context(), query, args...).Scan(&value), qt.IsNil, qt.Commentf("query: %s", query))
	return value
}

// waitForStatement waits until running, given arg, answers that a session runs
// the sleep.
func waitForStatement(c *qt.C, conn *dbschema.DatabaseConnection, running string, arg any) {
	c.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var sessions int64
		err := conn.QueryRowContext(c.Context(), running, arg).Scan(&sessions)
		if err == nil && sessions > 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.Fatalf("no session ran the sleep within ten seconds: %s", running)
}
