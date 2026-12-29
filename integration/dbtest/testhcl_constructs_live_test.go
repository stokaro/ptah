//go:build integration

package dbtest_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/migration/dbtest"
)

// TestLoadCasesOfKind_TheConstructsRunAgainstPostgreSQL is the integration
// coverage the epic's own acceptance row asks for, and the shape matters.
//
// The other PostgreSQL test in this package builds its cases in Go, so it
// exercises the engine and the server and NOT the `.test.hcl` reader: with
// `ParseAtlasTestCases` stubbed out it still passes. This one carries every
// construct from HCL TEXT through a run against a live server, so the reader is
// on the path it measures.
//
// Each construct is asserted by something the server had to do: the mapping's
// key names the column the case inserts, the `catch` establishes the table is
// absent before it exists, and the `output` compares a whole result set.
func TestLoadCasesOfKind_TheConstructsRunAgainstPostgreSQL(t *testing.T) {
	c := qt.New(t)
	serverURL := dbtarget.URL(c, dbtarget.PostgreSQL)

	dir := t.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "payload.txt"), []byte("from-a-file"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "c.test.hcl"), []byte(`
variable "prefix" {
  default = "acct"
}

test "migrate" "constructs" {
  for_each = { alpha = "one", beta = "two" }
  parallel = true

  log { message = "case ${self.name} for ${each.key}" }

  catch { sql = "SELECT * FROM accounts" }

  exec { sql = "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT)" }
  exec { sql = "INSERT INTO accounts (id, name) VALUES (1, '${var.prefix}-${each.value}')" }

  exec {
    sql    = "SELECT id, name FROM accounts ORDER BY id"
    output = "1,acct-${each.value}"
  }

  exec {
    sql   = "SELECT name FROM accounts"
    match = "^acct-"
  }

  assert {
    sql           = "SELECT COUNT(*) = 1 FROM accounts"
    error_message = "exactly one account"
  }

  exec { sql = "SELECT '${file("payload.txt")}'" }

  cleanup { sql = "DROP TABLE accounts" }
}

test "migrate" "skipped" {
  skip = true
  exec { sql = "THIS WOULD FAIL LOUDLY" }
}
`), 0o600), qt.IsNil)

	cases, err := dbtest.LoadCasesOfKind(dir, dbtest.AtlasTestKindMigrate)
	c.Assert(err, qt.IsNil)
	c.Assert(cases, qt.HasLen, 3)

	report, err := dbtest.RunMigrationTest(context.Background(), dbtest.Options{
		Runtime:     must.Must(builtin.New()),
		DBURL:       serverURL,
		Parallelism: 2,
		Cases:       cases,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("report: %s", report.Text()))

	// A mapping names each instance by its KEY, and the order is the sorted key
	// order. Asserting the ordinal instead is the defect stokaro/ptah#2933
	// removed: an ordinal moves whenever a key sorting earlier is added, so a
	// pinned `--run constructs/1` goes on passing against a different case, and
	// a report naming one cannot be traced back to the key that failed.
	//
	// Each ran against a database of its own -- the `catch` in both proves the
	// table was absent when each began.
	c.Assert(report.Cases[0].Name, qt.Equals, "constructs/alpha")
	c.Assert(report.Cases[1].Name, qt.Equals, "constructs/beta")
	c.Assert(report.Cases[2].Skipped, qt.IsTrue)
}

func TestHCLTestDateAndTimestamp(t *testing.T) {
	c := qt.New(t)
	cases, err := dbtest.ParseAtlasTestCases([]byte(`test "migrate" "temporal" {
 exec {
 sql = "SELECT date '2024-01-23', timestamp '2024-01-23 00:51:54', timestamp '2024-01-23 00:51:54.125'"
 output = "2024-01-23,2024-01-23 00:51:54,2024-01-23 00:51:54.125"
 }
}`), "input.test.hcl", dbtest.AtlasTestKindMigrate)
	c.Assert(err, qt.IsNil)
	report, err := dbtest.RunMigrationTest(t.Context(), dbtest.Options{Runtime: must.Must(builtin.New()), DBURL: dbtarget.URL(c, dbtarget.PostgreSQL), Cases: cases})
	c.Assert(err, qt.IsNil)
	c.Assert(report.Failed(), qt.IsFalse, qt.Commentf("%s", report.Text()))
}

func TestSQLStepStatementsShareSessionAndCheckLastResult(t *testing.T) {
	for _, target := range []dbtarget.Engine{dbtarget.PostgreSQL, dbtarget.MySQL} {
		t.Run(target.String(), func(t *testing.T) {
			c := qt.New(t)
			db := dbtarget.URL(c, target)
			cases, err := dbtest.ParseAtlasTestCases([]byte(`test "schema" "insert" {
 exec { sql = "CREATE TEMPORARY TABLE step_t(id int); INSERT INTO step_t VALUES (1); INSERT INTO step_t VALUES (2)" }
 exec {
 sql = "CREATE TEMPORARY TABLE step_last(id int); INSERT INTO step_last VALUES (1); SELECT count(*) FROM step_last"
 output="1"
 }
 catch { sql = "SELECT 1; SELECT 2" }
}`), "multi.test.hcl", dbtest.AtlasTestKindSchema)
			c.Assert(err, qt.IsNil)
			report, err := dbtest.RunSchemaTest(t.Context(), dbtest.SchemaOptions{Runtime: must.Must(builtin.New()), Cases: cases, DBURL: db})
			c.Assert(err, qt.IsNil)
			c.Assert(report.Failed(), qt.IsTrue)
			c.Assert(report.Cases[0].Steps, qt.HasLen, 3, qt.Commentf("%s", report.Text()))
			c.Assert(report.Cases[0].Steps[2].Detail, qt.Contains, "query succeeded")
		})
	}
}
