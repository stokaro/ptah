//go:build integration

package dbtest_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

type workloadEngine struct {
	name, driver, sessions string
	engine                 dbtarget.Engine
}

// workloadEngines are the servers a workload runs on, with an account that can
// create the database each case gets, the driver that reads them directly, and
// the sessions that still run or last ran a text.
var workloadEngines = []workloadEngine{
	{"PostgreSQL", "pgx", "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND query LIKE $1", dbtarget.PostgreSQL},
	{"MySQL", "mysql", "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID <> CONNECTION_ID() AND INFO LIKE ?", dbtarget.MySQLAdmin},
}

// appSteps prepare the table the traffic reads and writes. The step after them
// is the change.
func appSteps(change string, workload *dbtest.Workload) []dbtest.Step {
	return []dbtest.Step{
		{Name: "table", Exec: "CREATE TABLE workload_orders (id integer PRIMARY KEY, amount integer NOT NULL)"},
		{Name: "rows", Exec: "INSERT INTO workload_orders VALUES (1, 10), (2, 20), (3, 30)"},
		{Name: "change", Exec: change, Workload: workload},
	}
}

// appTraffic reads one row and writes another in a transaction.
func appTraffic(limits *dbtest.WorkloadLimits) *dbtest.Workload {
	return &dbtest.Workload{
		Connections: 3, Rate: 60, Before: new(300 * time.Millisecond), After: new(300 * time.Millisecond), Limits: limits,
		Statements: []string{
			"SELECT id, amount FROM workload_orders WHERE id = 1",
			"START TRANSACTION; UPDATE workload_orders SET amount = amount + 1 WHERE id = 2; COMMIT",
		},
	}
}

func runWorkloadCase(c *qt.C, engine dbtarget.Engine, steps []dbtest.Step) *dbtest.Report {
	c.Helper()
	report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{
		Runtime: must.Must(builtin.New()), DBURL: dbtarget.URL(c, engine), IsolateEachCase: true,
		Cases: []dbtest.Case{{Name: "traffic", Steps: steps}},
	})
	c.Assert(err, qt.IsNil)
	// The server drops the case's database, which a connection left in it
	// would prevent.
	c.Assert(report.Cases[0].Warnings, qt.HasLen, 0)
	return report
}

// A change the application does not notice passes strict limits, and the report
// says what ran before it, beside it and after it.
func TestWorkload_AChangeTheApplicationDoesNotNotice(t *testing.T) {
	for _, tt := range workloadEngines {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			traffic := appTraffic(&dbtest.WorkloadLimits{MaxErrors: new(0), MaxWait: new(20 * time.Second)})

			report := runWorkloadCase(c, tt.engine, append(
				appSteps("ALTER TABLE workload_orders ADD COLUMN note text", traffic),
				// The writes of the traffic are committed, so both kinds of
				// entry ran.
				dbtest.Step{Name: "written", Assert: &dbtest.Assertion{
					Query: "SELECT CASE WHEN amount > 24 THEN 'yes' ELSE 'no' END FROM workload_orders WHERE id = 2", Scalar: new("yes"),
				}},
			))

			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
			measured := report.Cases[0].Steps[2].Workload
			c.Assert(measured.Total.Errors, qt.Equals, 0)
			c.Assert(measured.Before.Statements > 5, qt.IsTrue, qt.Commentf("%+v", measured))
			c.Assert(measured.After.Statements > 5, qt.IsTrue, qt.Commentf("%+v", measured))
			c.Assert(measured.Total.Statements, qt.Equals,
				measured.Before.Statements+measured.During.Statements+measured.After.Statements)
			c.Assert(measured.Total.LongestWaitNS > 0, qt.IsTrue)
		})
	}
}

// A column the application still reads goes away. No statement fails before the
// step, and the case fails on the ones after it.
func TestWorkload_ARenamedColumnBreaksTheApplication_FailurePath(t *testing.T) {
	for _, tt := range workloadEngines {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			traffic := appTraffic(&dbtest.WorkloadLimits{MaxErrors: new(0)})

			report := runWorkloadCase(c, tt.engine, appSteps("ALTER TABLE workload_orders RENAME COLUMN amount TO total", traffic))

			c.Assert(report.Failed(), qt.IsTrue)
			step := report.Cases[0].Steps[2]
			c.Assert(step.Passed, qt.IsFalse)
			c.Assert(step.Workload.Before.Errors, qt.Equals, 0)
			c.Assert(step.Workload.After.Errors, qt.Equals, step.Workload.After.Statements)
			c.Assert(step.Workload.Violations, qt.HasLen, 1)
			c.Assert(step.Workload.Violations[0], qt.Matches, `\d+ error\(s\) are above the limit of 0`)
			c.Assert(step.Workload.Failures, qt.HasLen, 2)
			c.Assert(step.Workload.Failures[0].Error, qt.Contains, "amount")
			c.Assert(step.Detail, qt.Contains, "exec ok; workload on 3 connection(s): ")
			c.Assert(step.Detail, qt.Contains, "first error: ")
		})
	}
}

// A step that holds a row for a second makes a write of the same row wait for
// it, and the limit on the longest wait catches that.
func TestWorkload_AHeldLockMakesTheApplicationWait_FailurePath(t *testing.T) {
	sleeps := map[dbtarget.Engine]string{dbtarget.PostgreSQL: "length(pg_sleep(1)::text)", dbtarget.MySQLAdmin: "SLEEP(1)"}
	for _, tt := range workloadEngines {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			traffic := appTraffic(&dbtest.WorkloadLimits{MaxErrors: new(0), MaxWait: new(400 * time.Millisecond)})

			report := runWorkloadCase(c, tt.engine, appSteps(
				"START TRANSACTION; UPDATE workload_orders SET amount = amount + 1 WHERE id = 2; "+
					"UPDATE workload_orders SET amount = amount + "+sleeps[tt.engine]+" WHERE id = 3; COMMIT", traffic))

			c.Assert(report.Failed(), qt.IsTrue, qt.Commentf("%s", report.Text()))
			step := report.Cases[0].Steps[2]
			c.Assert(step.Workload.Total.Errors, qt.Equals, 0, qt.Commentf("%s", report.Text()))
			c.Assert(step.Workload.Violations, qt.HasLen, 1)
			c.Assert(step.Workload.Violations[0], qt.Matches, `a wait of .*s is above the limit of 400ms`)
			c.Assert(step.Workload.During.LongestWaitNS > int64(700*time.Millisecond), qt.IsTrue, qt.Commentf("%+v", step.Workload))
			c.Assert(step.Workload.During.LongestWaitNS, qt.Equals, step.Workload.Total.LongestWaitNS)
		})
	}
}

// A connection the server closes is one failed statement and is replaced, as an
// application's pool replaces it.
func TestWorkload_ALostConnectionIsOneError(t *testing.T) {
	tests := []struct {
		name, prepare, kill string
		engine              dbtarget.Engine
	}{
		{"PostgreSQL", "SELECT 1", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity " +
			"WHERE datname = current_database() AND pid <> pg_backend_pid()", dbtarget.PostgreSQL},
		{"MySQL", "CREATE PROCEDURE kill_others() BEGIN DECLARE done INT DEFAULT 0; DECLARE i BIGINT; " +
			"DECLARE others CURSOR FOR SELECT ID FROM information_schema.PROCESSLIST WHERE DB = DATABASE() AND ID <> CONNECTION_ID(); " +
			"DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = 1; OPEN others; " +
			"l: LOOP FETCH others INTO i; IF done THEN LEAVE l; END IF; KILL i; END LOOP; CLOSE others; END",
			"CALL kill_others()", dbtarget.MySQLAdmin},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			report := runWorkloadCase(c, tt.engine, []dbtest.Step{
				{Name: "prepare", Exec: tt.prepare},
				{Name: "change", Exec: tt.kill, Workload: &dbtest.Workload{
					Connections: 5, Rate: 50, Before: new(300 * time.Millisecond), After: new(time.Second),
					Statements: []string{"SELECT 1"}, Limits: &dbtest.WorkloadLimits{MaxErrors: new(5)},
				}},
			})

			// On MySQL a session can also be lost while it rolls back after a
			// statement that succeeded, which is no failed statement.
			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
			measured := report.Cases[0].Steps[1].Workload
			c.Assert(measured.Total.Errors > 0, qt.IsTrue, qt.Commentf("%s", report.Text()))
			c.Assert(measured.After.Statements > 20, qt.IsTrue, qt.Commentf("%s", report.Text()))
		})
	}
}

// The server reads some comments, and they arrive: the hint ends the statement
// after 300 milliseconds. A part of an entry that holds only comments is none of
// its statements.
func TestWorkload_KeepsAnOptimizerHint(t *testing.T) {
	c := qt.New(t)
	entry := "-- the slowest report\n" +
		strings.Replace(fmt.Sprintf(busyQuery, "total"), "SELECT ", "SELECT /*+ MAX_EXECUTION_TIME(300) */ ", 1) + "; -- done"

	report := runWorkloadCase(c, dbtarget.MySQLAdmin, busySteps(dbtest.Step{
		Name: "change", Exec: "SELECT 1", Workload: &dbtest.Workload{
			Connections: 1, Rate: 10, Before: new(200 * time.Millisecond), After: new(time.Duration(0)), Statements: []string{entry},
		},
	}))

	measured := report.Cases[0].Steps[2].Workload
	c.Assert(measured.Total.Errors, qt.Equals, 1, qt.Commentf("%s", report.Text()))
	c.Assert(measured.Failures[0].Error, qt.Matches, ".*maximum statement execution time exceeded.*")
	c.Assert(measured.Total.LongestWaitNS < int64(5*time.Second), qt.IsTrue, qt.Commentf("%s", report.Text()))
}

// sessionsRunning counts the sessions whose statement holds marker, until there
// are none or the time is up. The server notices a closed connection a moment
// after the client closed it.
func sessionsRunning(c *qt.C, driver, dsn, query, marker string) int {
	c.Helper()
	server, err := sql.Open(driver, dsn)
	c.Assert(err, qt.IsNil)
	defer server.Close()
	count := 0
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		c.Assert(server.QueryRowContext(context.Background(), query, "%"+marker+"%").Scan(&count), qt.IsNil)
		if count == 0 {
			break
		}
	}
	return count
}

// busyQuery keeps the server at work for hours over the 900 rows that busySteps
// writes, and holds a lock on their table. Unlike a sleep it does not look at the
// connection, so a server goes on with it after the client closed its side.
const busyQuery = "SELECT SUM(a.n * b.n * c.n) AS %s FROM workload_busy a, workload_busy b, workload_busy c, workload_busy d"

// busySteps are the rows of busyQuery and the steps after them.
func busySteps(steps ...dbtest.Step) []dbtest.Step {
	return append([]dbtest.Step{
		{Name: "table", Exec: "CREATE TABLE workload_busy (id integer PRIMARY KEY, n integer NOT NULL)"},
		{Name: "rows", Exec: "INSERT INTO workload_busy WITH RECURSIVE s(i) AS " +
			"(SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 900) SELECT i, i FROM s"},
	}, steps...)
}

// A statement without an answer when the workload ends is ended on the server,
// so the next step gets the lock the statement held.
func TestWorkload_AStatementWithoutAnAnswerEndsOnTheServer(t *testing.T) {
	for _, tt := range workloadEngines {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			const marker = "ptah_workload_unanswered"
			ctx, cancel := context.WithTimeout(c.Context(), time.Minute)
			defer cancel()

			report, err := dbtest.RunMigrationTest(ctx, dbtest.Options{
				Runtime: must.Must(builtin.New()), DBURL: dbtarget.URL(c, tt.engine), IsolateEachCase: true,
				Cases: []dbtest.Case{{Name: "unanswered", Steps: busySteps(
					dbtest.Step{Name: "change", Exec: "SELECT 1", Workload: &dbtest.Workload{
						Connections: 3, Rate: 30, Before: new(200 * time.Millisecond), After: new(time.Duration(0)),
						Statements: []string{fmt.Sprintf(busyQuery, marker)},
					}},
					dbtest.Step{Name: "needs the lock", Exec: "ALTER TABLE workload_busy ADD COLUMN x integer"},
				)}},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
			c.Assert(report.Cases[0].Warnings, qt.HasLen, 0)
			measured := report.Cases[0].Steps[2].Workload
			c.Assert(measured.Total.Errors, qt.Equals, 3)
			c.Assert(measured.Failures, qt.HasLen, 1)
			c.Assert(measured.Failures[0].Error, qt.Equals, "no answer when the workload ended")
			c.Assert(sessionsRunning(c, tt.driver, dbtarget.DriverDSN(c, tt.engine), tt.sessions, marker), qt.Equals, 0)
		})
	}
}

// canceledRun is what a run that was canceled returned, and how long it took to.
type canceledRun struct {
	report *dbtest.Report
	err    error
	took   time.Duration
}

// madeMigrations is the history of every run that [runUntilRunning] starts.
var madeMigrations = fstest.MapFS{
	"0000000001_made.up.sql":   {Data: []byte("CREATE TABLE made (id integer);\n")},
	"0000000001_made.down.sql": {Data: []byte("DROP TABLE made;\n")},
}

// runUntilRunning runs the case against the database address names and cancels
// the run once count sessions of the server run marker.
func runUntilRunning(c *qt.C, target workloadEngine, address, marker string, count int, test dbtest.Case) canceledRun {
	c.Helper()
	ctx, cancel := context.WithTimeout(c.Context(), time.Minute)
	defer cancel()
	server, err := sql.Open(target.driver, dbtarget.DriverDSN(c, target.engine))
	c.Assert(err, qt.IsNil)
	defer server.Close()
	runtime := must.Must(builtin.New())
	ended := make(chan canceledRun, 1)
	go func() {
		report, err := dbtest.RunMigrationTest(ctx, dbtest.Options{
			Runtime: runtime, DBURL: address, MigrationsDir: "migrations", MigrationsFS: madeMigrations, Cases: []dbtest.Case{test},
		})
		ended <- canceledRun{report: report, err: err}
	}()
	running := 0
	for running < count && ctx.Err() == nil {
		c.Assert(server.QueryRowContext(ctx, target.sessions, "%"+marker+"%").Scan(&running), qt.IsNil)
		time.Sleep(20 * time.Millisecond)
	}
	canceled := time.Now()
	cancel()
	run := <-ended
	run.took = time.Since(canceled)
	return run
}

// A run canceled while its traffic is at work returns soon, and the server keeps
// neither the statements nor the connections.
func TestWorkload_ACanceledRunLeavesNoConnection(t *testing.T) {
	sleeps := map[dbtarget.Engine]string{dbtarget.PostgreSQL: "pg_sleep(60)", dbtarget.MySQLAdmin: "SLEEP(60)"}
	for _, tt := range workloadEngines {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			const marker = "ptah_workload_canceled"
			query := fmt.Sprintf(busyQuery, marker)
			address, dsn := dbtarget.Scratch(c, tt.engine), dbtarget.DriverDSN(c, tt.engine)

			run := runUntilRunning(c, tt, address, marker, 4, dbtest.Case{
				Name: "canceled", Steps: busySteps(dbtest.Step{
					Name: "change", Exec: "SELECT " + sleeps[tt.engine],
					Workload: &dbtest.Workload{Connections: 4, Rate: 100, Statements: []string{query}},
				}),
			})

			c.Assert(run.err, qt.ErrorIs, context.Canceled)
			c.Assert(run.err, qt.Not(qt.ErrorMatches), "(?s).*warning: .*")
			c.Assert(run.report, qt.IsNil)
			c.Assert(run.took < 10*time.Second, qt.IsTrue, qt.Commentf("%s", run.took))
			c.Assert(sessionsRunning(c, tt.driver, dsn, tt.sessions, marker), qt.Equals, 0)
		})
	}
}

// A canceled statement takes the session of its case down, with everything the case
// had set there. The names in the cleanup then mean something else on another
// session: each row has a cleanup that would reach the orders of the database
// itself. No step runs, and the error says which.
func TestRunMigrationTest_ACanceledCaseCleansUpOnNoOtherSession(t *testing.T) {
	sleep := map[dbtarget.Engine]string{dbtarget.PostgreSQL: "SELECT pg_sleep(60) AS ", dbtarget.MySQLAdmin: "SELECT SLEEP(60) AS "}
	exec := func(statements ...string) (steps []dbtest.Step) {
		for _, statement := range statements {
			steps = append(steps, dbtest.Step{Exec: statement})
		}
		return steps
	}
	tests := []struct {
		name    string
		target  workloadEngine
		steps   []dbtest.Step
		cleanup []dbtest.Step
		notRun  string
	}{
		{"PostgreSQL, the search path", workloadEngines[0],
			exec("CREATE SCHEMA app", "SET search_path TO app", "CREATE TABLE orders (id integer)"),
			[]dbtest.Step{{Exec: "DROP SCHEMA app"}, {Name: "its table", Exec: "DROP TABLE orders"}},
			`cleanup step 2 "its table", cleanup step 1`},
		{"PostgreSQL, a temporary table", workloadEngines[0],
			exec("CREATE TEMP TABLE orders (id integer)"), exec("DROP TABLE orders"), "cleanup step 1"},
		{"PostgreSQL, the role", workloadEngines[0],
			exec("SET ROLE pg_monitor"), exec("DELETE FROM orders"), "cleanup step 1"},
		{"MySQL, the database", workloadEngines[1],
			exec("USE mysql"), exec("DROP TABLE orders"), "cleanup step 1"},
		{"MySQL, a temporary table", workloadEngines[1],
			exec("CREATE TEMPORARY TABLE orders (id integer)"), exec("DROP TABLE orders"), "cleanup step 1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			address := dbtarget.Scratch(c, tt.target.engine)
			conn, err := dbschema.ConnectToDatabase(c.Context(), address)
			c.Assert(err, qt.IsNil)
			defer conn.Close()
			for _, statement := range []string{"CREATE TABLE orders (id integer)", "INSERT INTO orders VALUES (1)"} {
				_, err := conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil)
			}

			// MySQL goes on with a SLEEP after the client is gone, so a fixed marker
			// would be found before its time in the next run.
			marker := "ptah_case_" + randomHex(c)
			steps := append(tt.steps, exec(sleep[tt.target.engine]+marker)...)

			run := runUntilRunning(c, tt.target, address, marker, 1, dbtest.Case{Name: "canceled", Steps: steps, Cleanup: tt.cleanup})

			c.Assert(run.err, qt.ErrorIs, context.Canceled)
			c.Assert(run.err, qt.ErrorMatches, `(?s)run test case "canceled": context canceled\nwarning: case "canceled": `+tt.notRun+
				` did not run: the cancellation ended the session of the case, .*`)
			c.Assert(run.took < 10*time.Second, qt.IsTrue, qt.Commentf("%s", run.took))
			rows := 0
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM orders").Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, 1)
		})
	}
}

// A cleanup step that never used the session of the case does not miss it.
func TestRunMigrationTest_ACanceledCaseStillMigratesDown(t *testing.T) {
	sleeps := map[dbtarget.Engine]string{dbtarget.PostgreSQL: "pg_sleep(60)", dbtarget.MySQLAdmin: "SLEEP(60)"}
	for _, tt := range workloadEngines {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			marker := "ptah_case_" + randomHex(c)
			address := dbtarget.Scratch(c, tt.engine)

			run := runUntilRunning(c, tt, address, marker, 1, dbtest.Case{
				Name:    "canceled",
				Steps:   []dbtest.Step{{MigrateTo: "1"}, {Exec: "SELECT " + sleeps[tt.engine] + " AS " + marker}},
				Cleanup: []dbtest.Step{{MigrateTo: "0"}, {Exec: "SELECT 1"}},
			})

			c.Assert(run.err, qt.ErrorMatches, `(?s)run test case "canceled": context canceled\nwarning: case "canceled": cleanup step 2 did not run: [^\n]*`)
			conn, err := dbschema.ConnectToDatabase(c.Context(), address)
			c.Assert(err, qt.IsNil)
			defer conn.Close()
			tables := 0
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'made'").
				Scan(&tables), qt.IsNil)
			c.Assert(tables, qt.Equals, 0)
		})
	}
}

// The driver cancels a PostgreSQL statement in the background. The run waits for
// that, because a command that is interrupted exits as soon as it returns.
func TestWorkload_ACanceledRunWaitsForPostgreSQL(t *testing.T) {
	c := qt.New(t)
	const marker = "ptah_workload_waited"
	target := workloadEngines[0]
	address, dsn := dbtarget.Scratch(c, target.engine), dbtarget.DriverDSN(c, target.engine)
	server, err := sql.Open(target.driver, dsn)
	c.Assert(err, qt.IsNil)
	defer server.Close()
	c.Assert(server.PingContext(c.Context()), qt.IsNil)

	run := runUntilRunning(c, target, address, marker, 20, dbtest.Case{
		Name: "waited", Steps: busySteps(dbtest.Step{Name: "change", Exec: "SELECT pg_sleep(60)", Workload: &dbtest.Workload{
			Connections: 20, Rate: 400, Statements: []string{fmt.Sprintf(busyQuery, marker)},
		}}),
	})

	left := 0
	c.Assert(server.QueryRowContext(c.Context(), target.sessions, "%"+marker+"%").Scan(&left), qt.IsNil)
	c.Assert(run.err, qt.ErrorIs, context.Canceled)
	c.Assert(left, qt.Equals, 0)
}

// A statement that could not be ended is a warning that names its session. Here
// the account has used up its connections, so none is left to end it from.
func TestWorkload_AStatementThatCannotBeEndedIsReported_FailurePath(t *testing.T) {
	c := qt.New(t)
	const marker, account = "ptah_workload_unended", "ptah_wl_limited"
	address, dsn := dbtarget.Scratch(c, dbtarget.MySQLAdmin), dbtarget.DriverDSN(c, dbtarget.MySQLAdmin)
	// CI spells the host as tcp(host:port), which net/url does not read.
	scheme, rest, _ := strings.Cut(address, "://")
	_, host, _ := strings.Cut(rest, "@")
	limited := scheme + "://" + account + ":ptah-Test-1@" + host
	database := must.Must(atlasurl.ParseMySQLURL(address)).Database()
	admin, err := sql.Open("mysql", dsn)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(admin.Close(), qt.IsNil) })
	dropAccount := func() {
		_, dropErr := admin.ExecContext(context.Background(), "DROP USER IF EXISTS "+account)
		c.Check(dropErr, qt.IsNil)
	}
	dropAccount()
	c.Cleanup(dropAccount)
	_, err = admin.ExecContext(c.Context(), "CREATE USER "+account+" IDENTIFIED BY 'ptah-Test-1' WITH MAX_USER_CONNECTIONS 2")
	c.Assert(err, qt.IsNil)
	_, err = admin.ExecContext(c.Context(), "GRANT ALL ON `"+database+"`.* TO "+account)
	c.Assert(err, qt.IsNil)

	run := runUntilRunning(c, workloadEngines[1], limited, marker, 1, dbtest.Case{
		Name: "unended", Steps: busySteps(dbtest.Step{Name: "change", Exec: "SELECT SLEEP(60)", Workload: &dbtest.Workload{
			Connections: 1, Rate: 10, Statements: []string{fmt.Sprintf(busyQuery, marker)},
		}}),
	})

	c.Assert(run.report, qt.IsNil)
	c.Assert(run.err, qt.ErrorIs, context.Canceled)
	c.Assert(run.err, qt.ErrorMatches, `(?s).*\nwarning: case "unended": the server can still run the last statement of `+
		`workload session\(s\) \d+ and hold its locks, because ending them failed: .*max_user_connections.*`)
	var left int
	c.Assert(admin.QueryRowContext(c.Context(), "SELECT ID FROM information_schema.PROCESSLIST WHERE INFO LIKE ? AND USER = ?",
		"%"+marker+"%", account).Scan(&left), qt.IsNil)
	_, err = admin.ExecContext(c.Context(), fmt.Sprintf("KILL %d", left))
	c.Assert(err, qt.IsNil)
}

// The profile measures the step and not the traffic's time before and after it,
// and the rows it fingerprints are the ones the case prepared, as in a run
// without the traffic.
func TestWorkload_BesideAProfiledStep(t *testing.T) {
	c := qt.New(t)
	run := func(traffic *dbtest.Workload) dbtest.CaseResult {
		steps := appSteps("ALTER TABLE workload_orders ADD COLUMN note text", traffic)
		steps[2].Profile = true
		report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{
			Runtime: must.Must(builtin.New()), DBURL: dbtarget.URL(c, dbtarget.PostgreSQL),
			Cases: []dbtest.Case{{Name: "traffic", Steps: steps}}, Profile: &dbtest.ProfileOptions{},
		})
		c.Assert(err, qt.IsNil)
		c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
		return report.Cases[0]
	}

	busy, quiet := run(appTraffic(nil)), run(nil)

	c.Assert(busy.Profile.Steps, qt.HasLen, 1)
	c.Assert(busy.Profile.Steps[0].ElapsedNS < int64(300*time.Millisecond), qt.IsTrue)
	c.Assert(busy.Profile.Preparation.Tables, qt.HasLen, 1)
	c.Assert(busy.Profile.Preparation.Tables, qt.DeepEquals, quiet.Profile.Preparation.Tables)
	c.Assert(busy.Steps[2].Workload.Before.Statements > 0, qt.IsTrue)
}

// lockingEngines are statements that hold a lock against writers: of the traffic
// for a tenth of a second at a time, and of the step for longer than the limit.
// idle takes as long as the step and locks nothing.
var lockingEngines = []struct {
	name, traffic, idle, locks string
	engine                     dbtarget.Engine
}{
	{"PostgreSQL", "BEGIN; LOCK TABLE workload_orders IN SHARE ROW EXCLUSIVE MODE; SELECT pg_sleep(0.1); COMMIT", "SELECT pg_sleep(0.6)",
		"BEGIN; LOCK TABLE workload_orders IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(0.3); COMMIT", dbtarget.PostgreSQL},
	{"MySQL", "LOCK TABLES workload_orders WRITE; DO SLEEP(0.1); UNLOCK TABLES", "DO SLEEP(0.6)",
		"LOCK TABLES workload_orders WRITE; DO SLEEP(0.3); UNLOCK TABLES", dbtarget.MySQLAdmin},
}

// runBesideLocks runs a step whose own limit on blocking is 50 milliseconds
// beside traffic that blocks writers for longer, and returns the case and the
// locks of the traffic that the profile saw block writers.
func runBesideLocks(c *qt.C, engine dbtarget.Engine, change, traffic string) (result dbtest.CaseResult, ofTraffic int) {
	c.Helper()
	steps := appSteps(change, &dbtest.Workload{Connections: 2, Rate: 20, Statements: []string{traffic}})
	steps[2].ProfileLimits = &dbtest.ProfileLimits{MaxBlocking: new(50 * time.Millisecond)}
	result = runWorkloadCase(c, engine, steps).Cases[0]
	c.Assert(result.Profile.Steps, qt.HasLen, 1)
	for _, lock := range result.Profile.Steps[0].Locks.Locks {
		if lock.Workload && lock.BlocksWrites && lock.Preexisting && lock.AtLeastNS > int64(50*time.Millisecond) {
			ofTraffic++
		}
	}
	return result, ofTraffic
}

// The blocking limit of a step is about the step. The locks of its own traffic
// stay in the profile, marked as such, and do not count.
func TestWorkload_ItsLocksAreNotTheOnesOfTheStep(t *testing.T) {
	for _, tt := range lockingEngines {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result, ofTraffic := runBesideLocks(c, tt.engine, tt.idle, tt.traffic)

			c.Assert(result.Profile.Violations, qt.HasLen, 0)
			c.Assert(result.Passed, qt.IsTrue)
			c.Assert(ofTraffic > 0, qt.IsTrue, qt.Commentf("%+v", result.Profile.Steps[0].Locks))
		})
	}
}

func TestWorkload_TheLocksOfTheStepStillCount_FailurePath(t *testing.T) {
	for _, tt := range lockingEngines {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			result, _ := runBesideLocks(c, tt.engine, tt.locks, tt.traffic)

			c.Assert(result.Passed, qt.IsFalse)
			c.Assert(len(result.Profile.Violations) > 0, qt.IsTrue, qt.Commentf("%+v", result.Profile.Steps[0].Locks))
			c.Assert(result.Profile.Violations[0].Rule, qt.Equals, "max blocking 50ms")
		})
	}
}

// A server that speaks the protocol of a served engine is refused by the name
// the server gives, before the first case.
func TestWorkload_RefusesAnotherEngineBehindTheSameProtocol_FailurePath(t *testing.T) {
	tests := []struct {
		name, scheme, want string
		engine             dbtarget.Engine
	}{
		{"MariaDB", "mysql", `workload refused: test case "traffic", step 3: a workload runs on mysql and postgres, and the test database is mariadb`, dbtarget.MariaDB},
		{"CockroachDB", "postgres", `workload refused: test case "traffic", step 3: a workload runs on mysql and postgres, and the test database is cockroachdb`, dbtarget.CockroachDB},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			_, address, _ := strings.Cut(dbtarget.URL(c, tt.engine), "://")

			report, err := dbtest.RunMigrationTest(c.Context(), dbtest.Options{
				Runtime: must.Must(builtin.New()), DBURL: tt.scheme + "://" + address,
				Cases: []dbtest.Case{{Name: "traffic", Steps: appSteps("SELECT 1", appTraffic(nil))}},
			})

			c.Assert(err, qt.ErrorIs, dbtest.ErrWorkloadRefused)
			c.Assert(err, qt.ErrorMatches, tt.want)
			c.Assert(report, qt.IsNil)
		})
	}
}
