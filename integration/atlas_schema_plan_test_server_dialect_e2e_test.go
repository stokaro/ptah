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
// holding snapshot, and returns the directory holding both.
func planTestSnapshotDir(c *qt.C, snapshot string) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "snapshot.sql"), []byte(snapshot), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "plan.test.hcl"), []byte(`test "plan" "server dialect" {
  schema {
    url = "file://snapshot.sql"
  }
}
`), 0o600), qt.IsNil)
	return dir
}

// TestCompatSchemaPlanTestReadsTheSnapshotForTheCockroachDBServerE2E runs a
// plan case through a postgres:// dev URL that reaches CockroachDB. The
// snapshot holds a NOT VISIBLE index, which only the CockroachDB dialect
// reads: read for the scheme's PostgreSQL dialect, the case fails with
// `unsupported SQL statement: NOT`. The index the case created is read back
// from the server.
func TestCompatSchemaPlanTestReadsTheSnapshotForTheCockroachDBServerE2E(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.CockroachDB),
		"DROP DATABASE IF EXISTS %s CASCADE", renameInPath)
	devURL := postgresFamilyDriverURL(c, dev)
	dir := planTestSnapshotDir(c, "CREATE TABLE t (id INT PRIMARY KEY, v INT);\n"+
		"CREATE INDEX v_idx ON t (v) NOT VISIBLE;\n")

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "plan", "test", "--dev-url", devURL, ".")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	var visible bool
	err := connectDevDialect(c, dev).QueryRowContext(c.Context(),
		"SELECT DISTINCT visible FROM [SHOW INDEXES FROM t] WHERE index_name = 'v_idx'").Scan(&visible)
	c.Assert(err, qt.IsNil)
	c.Assert(visible, qt.IsFalse)
}

// TestCompatSchemaPlanTestReadsTheSnapshotForTheMariaDBServerE2E runs a plan
// case through a mysql:// dev URL that reaches MariaDB. The snapshot holds an
// IGNORED index, which only the MariaDB dialect reads: read for the scheme's
// MySQL dialect, the case fails because MySQL 8.4 answers the clause with
// ERROR 1064. The index the case created is read back from the server.
func TestCompatSchemaPlanTestReadsTheSnapshotForTheMariaDBServerE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMariaSchemeScratch(c)
	database := scratch.database(c, "plan_dialect")
	dir := planTestSnapshotDir(c, "CREATE TABLE t (id INT PRIMARY KEY, v INT);\n"+
		"CREATE INDEX v_idx ON t (v) IGNORED;\n")

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"schema", "plan", "test", "--dev-url", scratch.url("mysql://{userinfo}@{addr}/{db}", database), ".")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	var ignored string
	err := scratch.admin.QueryRowContext(c.Context(), `
		SELECT IGNORED FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 't' AND INDEX_NAME = 'v_idx'`,
		database,
	).Scan(&ignored)
	c.Assert(err, qt.IsNil)
	c.Assert(ignored, qt.Equals, "YES")
}
