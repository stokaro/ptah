//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// planTestSnapshotDir writes a plan case whose schema block names a snapshot
// holding snapshot. Check the index inside the case, while the dev
// database still holds the schema. Each query counts matching indexes.
func planTestSnapshotDir(c *qt.C, snapshot, query string) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "snapshot.sql"), []byte(snapshot), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "plan.test.hcl"), []byte(`test "plan" "server dialect" {
  schema {
    url = "file://snapshot.sql"
  }
  exec {
    sql = "`+query+`"
    output = "1"
  }
}
`), 0o600), qt.IsNil)
	return dir
}

// TestCompatSchemaPlanTestReadsTheSnapshotForTheCockroachDBServerE2E runs a
// plan case through a postgres:// dev URL that reaches CockroachDB. The
// snapshot holds a NOT VISIBLE index, which only the CockroachDB dialect
// reads: read for the scheme's PostgreSQL dialect, the case fails with
// `unsupported SQL statement: NOT`.
func TestCompatSchemaPlanTestReadsTheSnapshotForTheCockroachDBServerE2E(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.CockroachDB),
		"DROP DATABASE IF EXISTS %s CASCADE", renameInPath)
	devURL := postgresFamilyDriverURL(c, dev)
	dir := planTestSnapshotDir(c, "CREATE TABLE t (id INT PRIMARY KEY, v INT);\n"+
		"CREATE INDEX v_idx ON t (v) NOT VISIBLE;\n",
		"SELECT count(*) FROM [SHOW INDEXES FROM t] WHERE index_name = 'v_idx' AND NOT visible AND column_name = 'v'")

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "plan", "test", "--dev-url", devURL, ".")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	var remaining int
	err := connectDevDialect(c, dev).QueryRowContext(c.Context(),
		"SELECT count(*) FROM information_schema.tables WHERE table_catalog = current_database() AND table_schema = 'public' AND table_name = 't'").Scan(&remaining)
	c.Assert(err, qt.IsNil)
	c.Assert(remaining, qt.Equals, 0)
}

// TestCompatSchemaPlanTestReadsTheSnapshotForTheMariaDBServerE2E runs a plan
// case through a mysql:// dev URL that reaches MariaDB. The snapshot holds an
// IGNORED index, which only the MariaDB dialect reads: read for the scheme's
// MySQL dialect, the case fails because MySQL 8.4 answers the clause with
// ERROR 1064.
func TestCompatSchemaPlanTestReadsTheSnapshotForTheMariaDBServerE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMariaSchemeScratch(c)
	database := scratch.database(c, "plan_dialect")
	dir := planTestSnapshotDir(c, "CREATE TABLE t (id INT PRIMARY KEY, v INT);\n"+
		"CREATE INDEX v_idx ON t (v) IGNORED;\n",
		"SELECT count(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 't' AND INDEX_NAME = 'v_idx' AND IGNORED = 'YES'")

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"schema", "plan", "test", "--dev-url", scratch.url("mysql://{userinfo}@{addr}/{db}", database), ".")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	var remaining int
	err := scratch.admin.QueryRowContext(c.Context(),
		"SELECT count(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 't'", database,
	).Scan(&remaining)
	c.Assert(err, qt.IsNil)
	c.Assert(remaining, qt.Equals, 0)
}
