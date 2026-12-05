//go:build integration

package valuerounding_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/internal/clirun"
	"ptah.run/internal/roundingcheck"
	"ptah.run/internal/roundingscan"
)

// gatedEngine runs a migration whose first statement writes to a table another
// session holds, gate, so the run stops between its checks and the statement
// that converts prices.amount for as long as the test keeps gate.
type gatedEngine struct {
	lockingEngine
	dialect string
	// held is the type amount holds.
	held string
	// gate creates gate.
	gate string
	// hold are the statements a session runs to keep every writer out of gate
	// until it runs release.
	hold    []string
	release string
	// waiting counts the sessions that wait to write to gate, as a string.
	waiting string
	// convert is the statement of the migration that converts amount.
	convert string
	// up are the arguments `migrations up` takes past the database and the
	// directory.
	up []string
}

var gatedPostgres = gatedEngine{
	lockingEngine: lockingEngines[0], dialect: "postgres", held: "numeric(8,3)",
	gate:    "CREATE TABLE gate (id int)",
	hold:    []string{"BEGIN", "LOCK TABLE gate IN ACCESS EXCLUSIVE MODE"},
	release: "COMMIT",
	waiting: "SELECT count(*)::text FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO gate%'",
	convert: "ALTER TABLE prices ALTER COLUMN amount TYPE numeric(8,1);",
}

var gatedSQLServer = gatedEngine{
	lockingEngine: lockingEngines[1], dialect: "sqlserver", held: "DECIMAL(8,3)",
	gate:    "CREATE TABLE gate (id INT)",
	hold:    []string{"BEGIN TRANSACTION", "SELECT COUNT(*) FROM gate WITH (TABLOCKX, HOLDLOCK)"},
	release: "COMMIT TRANSACTION",
	// The server parameterizes the statement and quotes the table, as
	// (@1 int)INSERT INTO [gate] values(@1).
	waiting: "SELECT CONVERT(varchar(10), COUNT(*)) FROM sys.dm_exec_requests AS r " +
		"CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) AS t WHERE r.blocking_session_id <> 0 AND t.text LIKE '%INSERT INTO%gate%'",
	convert: "ALTER TABLE prices ALTER COLUMN amount DECIMAL(8,1) NULL;",
}

var gatedMySQLFamily = []gatedEngine{
	{
		lockingEngine: lockingEngines[2], dialect: "mysql", held: "decimal(8,3)",
		gate: "CREATE TABLE gate (id int)", hold: []string{"LOCK TABLES gate WRITE"}, release: "UNLOCK TABLES",
		waiting: "SELECT CAST(COUNT(*) AS CHAR) FROM information_schema.processlist " +
			"WHERE info LIKE 'INSERT INTO gate%' AND state LIKE 'Waiting for table%'",
		convert: "ALTER TABLE prices MODIFY COLUMN amount decimal(8,1) NULL;",
	},
	{
		lockingEngine: lockingEngines[3], dialect: "mariadb", held: "decimal(8,3)",
		gate: "CREATE TABLE gate (id int)", hold: []string{"LOCK TABLES gate WRITE"}, release: "UNLOCK TABLES",
		waiting: "SELECT CAST(COUNT(*) AS CHAR) FROM information_schema.processlist " +
			"WHERE info LIKE 'INSERT INTO gate%' AND state LIKE 'Waiting for table%'",
		convert: "ALTER TABLE prices MODIFY COLUMN amount decimal(8,1) NULL;",
	},
}

// gatedDirectory writes a migration directory of one up file: the check of
// amount `migrations generate` writes, a write to gate, and the conversion.
func gatedDirectory(c *qt.C, engine gatedEngine) string {
	c.Helper()
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.Mkdir(dir, 0o750), qt.IsNil)
	checks := must.Must(roundingcheck.Checked(engine.dialect, []roundingscan.Change{{
		Table: "prices", Column: "amount", HeldType: engine.held, DeclaredType: engine.declared,
	}}))
	body := checks + "INSERT INTO gate VALUES (1);\n" + engine.convert + "\n"
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_lower_scale.up.sql"), []byte(body), 0o600), qt.IsNil)
	return dir
}

// gatedRun is `migrations up` over dir on target, started and left running.
type gatedRun struct {
	cmd            *exec.Cmd
	stdout, stderr bytes.Buffer
	// ended receives the run's end once, and is closed then.
	ended chan error
	end   error
}

// startUp starts `migrations up` over dir on target.
func startUp(c *qt.C, target, dir string, extra []string) *gatedRun {
	c.Helper()
	program := clirun.Build(c, clirun.Ptah)
	ctx, cancel := context.WithTimeout(c.Context(), 2*time.Minute)
	c.Cleanup(cancel)
	run := &gatedRun{}
	args := append([]string{"migrations", "up", "--db-url", target, "--migrations-dir", dir}, extra...)
	run.cmd = exec.CommandContext(ctx, program, args...)
	run.cmd.Dir = c.TempDir()
	run.cmd.Stdout = &run.stdout
	run.cmd.Stderr = &run.stderr
	c.Assert(run.cmd.Start(), qt.IsNil)
	run.ended = make(chan error, 1)
	go func() {
		run.ended <- run.cmd.Wait()
		close(run.ended)
	}()
	return run
}

// wait waits for the run to end and returns how it ended.
func (r *gatedRun) wait() clirun.Result {
	for err := range r.ended {
		r.end = err
	}
	code := 0
	if exited, ok := errors.AsType[*exec.ExitError](r.end); ok {
		code = exited.ExitCode()
	}
	return clirun.Result{Stdout: r.stdout.String(), Stderr: r.stderr.String(), ExitCode: code}
}

// awaitWaiting polls target until a session waits to write to gate, which is
// the run, held between its checks and the conversion. A run that ends first
// fails the test with what it printed.
func awaitWaiting(c *qt.C, target, waiting string, run *gatedRun) {
	c.Helper()
	deadline := time.Now().Add(time.Minute)
	for read(c, target, waiting) == "0" {
		c.Assert(time.Now().Before(deadline), qt.IsTrue, qt.Commentf("no session waited to write to gate"))
		select {
		case err := <-run.ended:
			run.end = err
			c.Fatalf("the run ended before it wrote to gate: %v\n%s", err, outcome(run.wait()))
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// heldGate starts `migrations up` of engine's directory on a database of its
// own while another session holds gate, and returns when the run waits on
// gate, with the database, the run and that session.
func heldGate(c *qt.C, engine gatedEngine) (string, *gatedRun, func()) {
	c.Helper()
	target := engine.server.scratch(c, engine.table, engine.row, engine.gate)
	dir := gatedDirectory(c, engine)
	holder := pinnedSession(c, target)
	for _, statement := range engine.hold {
		_, err := holder.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	run := startUp(c, target, dir, engine.up)
	awaitWaiting(c, target, engine.waiting, run)
	release := func() {
		_, err := holder.ExecContext(c.Context(), engine.release)
		c.Assert(err, qt.IsNil)
	}
	return target, run, release
}

// TestMigrationsUpKeepsWritersOutFromItsChecksE2E holds `migrations up`
// between its checks and the statement that converts the column, and writes a
// row with digits from another session then. The run's transaction took the
// table lock before its first statement and read the rows again under it, so
// the writer waits and gives up after a second, and the conversion runs over
// the rows the read saw. Without the lock the row commits and the conversion
// rounds it.
func TestMigrationsUpKeepsWritersOutFromItsChecksE2E(t *testing.T) {
	for _, engine := range []gatedEngine{gatedPostgres, gatedSQLServer} {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target, run, release := heldGate(c, engine)
			writer := pinnedSession(c, target)
			_, err := writer.ExecContext(c.Context(), engine.patient)
			c.Assert(err, qt.IsNil)

			_, writeErr := writer.ExecContext(c.Context(), "INSERT INTO prices VALUES (2, 1234.543)")
			release()
			result := run.wait()

			c.Assert(writeErr, qt.ErrorMatches, engine.timedOut)
			c.Assert(result.ExitCode, qt.Equals, 0, outcome(result))
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.converted)
		})
	}
}

// TestMigrationsUpReadsTheRowsAgainBeforeTheConversionE2E holds `migrations
// up` between its checks and the statement that converts the column, where no
// lock covers the table yet, and commits a row with digits from another session
// then. On MySQL and MariaDB the lock belongs to a session and keeps it from
// every other table, so the run takes it right before the conversion; under
// --tx-mode none PostgreSQL takes it in a transaction of the conversion's own.
// Either way the run reads the rows again under the lock: it refuses, and the
// value stays. Without that read the conversion rounds the row.
func TestMigrationsUpReadsTheRowsAgainBeforeTheConversionE2E(t *testing.T) {
	outsideTransaction := gatedPostgres
	outsideTransaction.name = "postgres outside a transaction"
	outsideTransaction.up = []string{"--tx-mode", "none"}
	for _, engine := range append(slices.Clone(gatedMySQLFamily), outsideTransaction) {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			target, run, release := heldGate(c, engine)

			writer := pinnedSession(c, target)
			_, writeErr := writer.ExecContext(c.Context(), "INSERT INTO prices VALUES (2, 1234.543)")
			release()
			result := run.wait()

			c.Assert(writeErr, qt.IsNil)
			c.Assert(result.ExitCode, qt.Not(qt.Equals), 0, outcome(result))
			c.Assert(result.Stderr, qt.Contains, "The check held when the migration started; a row written since holds such a value")
			c.Assert(read(c, target, engine.readBack), qt.Equals, "1234.543,1.500")
		})
	}
}

// unlockedWarning is how a run says that it reads a table's rows without a lock
// that keeps writers out until the conversion, before the reason.
const unlockedWarning = "before its column type change without a lock that keeps writers out, because "

// unlockedEngines are the engines whose dialect states no such lock, and the
// reason a run on each gives.
var unlockedEngines = []struct{ name, reason string }{
	{name: "cockroachdb", reason: "CockroachDB has no LOCK TABLE and converts a column after the transaction commits"},
	{name: "yugabytedb", reason: "YugabyteDB takes no table lock that keeps writers out unless the cluster enables table-level locks"},
	{name: "clickhouse", reason: "ClickHouse has no table lock"},
}

// TestSchemaApplyWarnsWhereNoLockKeepsWritersOutE2E applies a change that
// keeps fewer digits on each engine without a table lock. The rows fit, so the
// run applies, and it says that a row written after its read of the table is
// converted without being read, and why.
func TestSchemaApplyWarnsWhereNoLockKeepsWritersOutE2E(t *testing.T) {
	for _, unlocked := range unlockedEngines {
		t.Run(unlocked.name, func(t *testing.T) {
			c := qt.New(t)
			engine := engineNamed(c, unlocked.name)
			target := engine.server.scratch(c, engine.table, engine.fits)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, unlockedWarning+unlocked.reason)
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.fitted)
		})
	}
}

// TestMigrationsUpWarnsWhereNoLockKeepsWritersOutE2E runs the file `migrations
// generate` wrote on each engine without a table lock. Its checks hold, so the
// run applies, and it says why no lock keeps writers out after them.
func TestMigrationsUpWarnsWhereNoLockKeepsWritersOutE2E(t *testing.T) {
	for _, unlocked := range unlockedEngines {
		t.Run(unlocked.name, func(t *testing.T) {
			c := qt.New(t)
			engine := engineNamed(c, unlocked.name)
			target := engine.server.scratch(c, engine.table, engine.fits)
			dir, _ := generated(c, engine, target)

			applied := up(c, target, dir)

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(applied.Stderr, qt.Contains, unlockedWarning+unlocked.reason)
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.fitted)
		})
	}
}

// TestSchemaApplyHoldsTheLockWithoutAWarningE2E is the control: on an engine
// whose dialect states a lock, the same change applies and says nothing about
// one.
func TestSchemaApplyHoldsTheLockWithoutAWarningE2E(t *testing.T) {
	for _, name := range []string{"postgres", "sqlserver", "mysql", "mariadb"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			engine := engineNamed(c, name)
			target := engine.server.scratch(c, engine.table, engine.fits)

			migrated := engine.server.scratch(c, engine.table, engine.fits)
			dir, _ := generated(c, engine, migrated)

			applied := ptah(c, "schema", "apply", "--db-url", target, "--schema-file", schemaFile(c, engine.desired), "--auto-approve")
			upped := up(c, migrated, dir)

			c.Assert(applied.ExitCode, qt.Equals, 0, outcome(applied))
			c.Assert(applied.Stderr, qt.Not(qt.Contains), unlockedWarning)
			c.Assert(upped.ExitCode, qt.Equals, 0, outcome(upped))
			c.Assert(upped.Stderr, qt.Not(qt.Contains), unlockedWarning)
			c.Assert(read(c, target, engine.readBack), qt.Equals, engine.fitted)
			c.Assert(read(c, migrated, engine.readBack), qt.Equals, engine.fitted)
		})
	}
}
