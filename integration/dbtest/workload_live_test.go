//go:build integration

package dbtest_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// workloadEngines are the servers a workload runs on, with an account that can
// create the database each case gets, the driver that reads them directly, and
// the sessions that still run or last ran a text.
var workloadEngines = []struct {
	name, driver, sessions string
	engine                 dbtarget.Engine
}{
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

// A run canceled while its traffic waits returns soon, and the server keeps no
// connection of it.
func TestWorkload_ACanceledRunLeavesNoConnection(t *testing.T) {
	sleeps := map[dbtarget.Engine]string{dbtarget.PostgreSQL: "pg_sleep(60)", dbtarget.MySQLAdmin: "SLEEP(60)"}
	for _, tt := range workloadEngines {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			const marker = "ptah_workload_canceled"
			sleep := "SELECT " + sleeps[tt.engine] + " AS " + marker
			ctx, cancel := context.WithTimeout(c.Context(), 2*time.Second)
			defer cancel()
			started := time.Now()

			report, err := dbtest.RunMigrationTest(ctx, dbtest.Options{
				Runtime: must.Must(builtin.New()), DBURL: dbtarget.URL(c, tt.engine), IsolateEachCase: true,
				Cases: []dbtest.Case{{Name: "canceled", Steps: []dbtest.Step{{
					Name: "change", Exec: sleep,
					Workload: &dbtest.Workload{Connections: 4, Rate: 100, Statements: []string{sleep}},
				}}}},
			})

			c.Assert(err, qt.ErrorIs, context.DeadlineExceeded)
			c.Assert(report, qt.IsNil)
			c.Assert(time.Since(started) < 20*time.Second, qt.IsTrue)
			c.Assert(sessionsRunning(c, tt.driver, dbtarget.DriverDSN(c, tt.engine), tt.sessions, marker), qt.Equals, 0)
		})
	}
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
