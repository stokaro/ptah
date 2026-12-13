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

// schemaTestServerDialectDir writes schema.sql holding schema and a case that
// writes a row into the table it declares, and returns the directory holding
// both.
func schemaTestServerDialectDir(c *qt.C, schema string) string {
	c.Helper()
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"), []byte(schema), 0o600), qt.IsNil)
	c.Assert(os.MkdirAll(filepath.Join(dir, "cases"), 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "cases", "cases.yaml"), []byte(`cases:
  - name: write a row
    steps:
      - name: insert
        exec: INSERT INTO t VALUES (1, 2)
`), 0o600), qt.IsNil)
	return dir
}

// cockroachNotVisibleSchema declares an index only the CockroachDB dialect
// reads: read for the PostgreSQL dialect a postgres:// scheme names, it fails
// with `unsupported SQL statement: NOT`.
const cockroachNotVisibleSchema = "CREATE TABLE t (id INT PRIMARY KEY, v INT);\n" +
	"CREATE INDEX v_idx ON t (v) NOT VISIBLE;\n"

// cockroachIndexVisible answers whether the server holds v_idx visible.
func cockroachIndexVisible(c *qt.C, url string) bool {
	c.Helper()
	var visible bool
	err := connectDevDialect(c, url).QueryRowContext(c.Context(),
		"SELECT DISTINCT visible FROM [SHOW INDEXES FROM t] WHERE index_name = 'v_idx'").Scan(&visible)
	c.Assert(err, qt.IsNil)
	return visible
}

// TestSchemaTestReadsTheSchemaFileForTheCockroachDBServerE2E runs `ptah schema
// test` through a postgres:// URL that reaches CockroachDB 25.4. The schema
// file is read as the server's dialect, the case passes, and the index it
// created is read back invisible from the server.
func TestSchemaTestReadsTheSchemaFileForTheCockroachDBServerE2E(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.CockroachDB25),
		"DROP DATABASE IF EXISTS %s CASCADE", renameInPath)
	dir := schemaTestServerDialectDir(c, cockroachNotVisibleSchema)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"schema", "test", "--dir", "cases", "--schema-file", "schema.sql", "--db-url", postgresFamilyDriverURL(c, dev))

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Contains, "1 cases, 1 passed, 0 failed")
	c.Assert(cockroachIndexVisible(c, dev), qt.IsFalse)
}

// TestCompatSchemaTestReadsTheSchemaFileForTheCockroachDBServerE2E runs
// `ptah-compat schema test`, which forwards to `ptah schema test`, through a
// postgres:// URL that reaches CockroachDB 25.4. The schema file is read as
// the server's dialect, and the case reads the index invisible. The run
// empties its --dev-url database on the way out, so the table is gone
// afterwards.
func TestCompatSchemaTestReadsTheSchemaFileForTheCockroachDBServerE2E(t *testing.T) {
	c := qt.New(t)
	dev := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.CockroachDB25),
		"DROP DATABASE IF EXISTS %s CASCADE", renameInPath)
	dir := schemaTestServerDialectDir(c, cockroachNotVisibleSchema)
	c.Assert(os.WriteFile(filepath.Join(dir, "cases", "cases.yaml"), []byte(`cases:
  - name: read the index
    steps:
      - name: invisible
        assert:
          query: SELECT count(DISTINCT index_name) FROM [SHOW INDEXES FROM t] WHERE index_name = 'v_idx' AND NOT visible
          scalar: "1"
`), 0o600), qt.IsNil)

	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"schema", "test", "-u", "file://schema.sql", "cases", "--dev-url", postgresFamilyDriverURL(c, dev))

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Contains, "1 cases, 1 passed, 0 failed")
	var tables int
	c.Assert(connectDevDialect(c, dev).QueryRowContext(c.Context(),
		"SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public'").Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, 0)
}

// TestSchemaTestReadsTheSchemaFileForTheMariaDBServerE2E runs `ptah schema
// test` through a mysql:// URL that reaches MariaDB. The schema file holds an
// IGNORED index, which only the MariaDB dialect reads: read for the scheme's
// MySQL dialect, the run is refused because MySQL 8.4 answers the clause with
// ERROR 1064. The index the case created is read back from the server.
func TestSchemaTestReadsTheSchemaFileForTheMariaDBServerE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMariaSchemeScratch(c)
	database := scratch.database(c, "schema_test_dialect")
	dir := schemaTestServerDialectDir(c, "CREATE TABLE t (id INT PRIMARY KEY, v INT);\n"+
		"CREATE INDEX v_idx ON t (v) IGNORED;\n")

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: dir},
		"schema", "test", "--dir", "cases", "--schema-file", "schema.sql",
		"--db-url", scratch.url("mysql://{userinfo}@{addr}/{db}", database))

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(run.Stdout, qt.Contains, "1 cases, 1 passed, 0 failed")
	var ignored string
	err := scratch.admin.QueryRowContext(c.Context(), `
		SELECT IGNORED FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 't' AND INDEX_NAME = 'v_idx'`,
		database,
	).Scan(&ignored)
	c.Assert(err, qt.IsNil)
	c.Assert(ignored, qt.Equals, "YES")
}
