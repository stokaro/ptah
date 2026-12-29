//go:build integration

package dbtest_test

import (
	"context"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// TestRunMigrationTest_ParallelCasesGetTheirOwnDatabaseOnAServer covers the
// half of per-case isolation SQLite cannot reach.
//
// A SQLite case is isolated by getting a file of its own, which exercises no
// server at all. On PostgreSQL the case's database is CREATEd on the server and
// DROPped afterwards, and nothing in the unit suite runs that path -- it is the
// one place a wrong URL, a name an engine refuses, or a drop that cannot run
// while a session holds the database would show up.
//
// Every case creates a table of the SAME name, so a shared database fails the
// second case on "already exists". Passing means each really did get its own.
func TestRunMigrationTest_ParallelCasesGetTheirOwnDatabaseOnAServer(t *testing.T) {
	c := qt.New(t)
	serverURL := dbtarget.URL(c, dbtarget.PostgreSQL)

	const cases = 6
	built := make([]dbtest.Case, 0, cases)
	for i := range cases {
		built = append(built, dbtest.Case{
			Name:     fmt.Sprintf("isolated-%02d", i),
			Parallel: true,
			Steps: []dbtest.Step{
				{Exec: "CREATE TABLE contended (id INTEGER PRIMARY KEY)"},
				{Exec: "INSERT INTO contended (id) VALUES (1)"},
				{Assert: &dbtest.Assertion{
					Query:    "SELECT COUNT(*) FROM contended",
					RowCount: new(1),
				}},
			},
		})
	}

	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime:     must.Must(builtin.New()),
		DBURL:       serverURL,
		Parallelism: 3,
		Cases:       built,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))
	c.Assert(report.Cases, qt.HasLen, cases)
	for i := range report.Cases {
		c.Assert(report.Cases[i].Passed, qt.IsTrue,
			qt.Commentf("case %s", report.Cases[i].Name))
	}
}

// TestRunMigrationTest_AScratchDatabaseIsRemovedAfterTheRun is the other half:
// the databases a run creates do not accumulate on the server.
//
// A suite run repeatedly against one server would otherwise leave a database
// behind per case per run, and nothing in the report would say so. The run
// connects as a role of its own, so the databases it owns are the ones it
// created, whatever else shares the server.
func TestRunMigrationTest_AScratchDatabaseIsRemovedAfterTheRun(t *testing.T) {
	c := qt.New(t)
	serverURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	role, roleURL := createRole(c, serverURL, "CREATEDB")

	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime: must.Must(builtin.New()),
		DBURL:   roleURL,
		Cases: []dbtest.Case{{
			Name:     "leaves nothing",
			Parallel: true,
			Steps:    []dbtest.Step{{Exec: "CREATE TABLE leftover (id INTEGER)"}},
		}},
	})

	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse)
	c.Assert(scratchDatabasesOf(c, serverURL, role), qt.HasLen, 0)
}

func TestDatabaseTestPostgresSessionLive(t *testing.T) {
	c := qt.New(t)
	opts := dbtest.Options{Runtime: must.Must(builtin.New()), MigrationsDir: t.TempDir(), DBURL: dbtarget.URL(c, dbtarget.PostgreSQL), Cases: []dbtest.Case{
		{Name: "rollback", Steps: []dbtest.Step{
			{Exec: "CREATE TEMP TABLE products(id int)"},
			{Exec: "BEGIN"},
			{Exec: "INSERT INTO products VALUES (1)"},
			{Exec: "ROLLBACK"},
			{Assert: &dbtest.Assertion{Query: "SELECT count(*) FROM products", Scalar: new("0")}},
			{Exec: "BEGIN; INSERT INTO products VALUES (2)"},
		}, Cleanup: []dbtest.Step{{Exec: "ROLLBACK"}}},
		{Name: "open", Steps: []dbtest.Step{{Exec: "BEGIN"}}},
		{Name: "mixed", Steps: []dbtest.Step{{Exec: "BEGIN"}, {MigrateTo: "latest"}}, Cleanup: []dbtest.Step{{Exec: "ROLLBACK"}}},
	}}
	report, err := dbtest.RunMigrationTest(t.Context(), opts)
	c.Assert(err, qt.IsNil)
	c.Assert(report.Cases, qt.HasLen, 3)
	c.Assert(report.Cases[0].Passed, qt.IsTrue, qt.Commentf("%+v", report.Cases[0]))
	c.Assert(report.Cases[1].CleanupFailed, qt.IsTrue)
	c.Assert(report.Cases[1].Steps[1].Detail, qt.Contains, "transaction open")
	c.Assert(report.Cases[2].Steps[1].Detail, qt.Contains, "roll back the open transaction")
	c.Assert(report.Cases[2].CleanupFailed, qt.IsFalse)
}
