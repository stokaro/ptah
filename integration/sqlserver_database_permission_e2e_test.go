//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSQLServerDatabasePermissionIsReportedE2E reads, plans against and
// generates a migration for a database whose role holds permissions on the
// database itself, `GRANT CREATE TABLE TO app` and `GRANT EXECUTE TO app`.
// Ptah models no permission on a SQL Server database, so each command leaves
// them out of what it compares, warns with the statement that gives each one,
// and compares the rest.
func TestSQLServerDatabasePermissionIsReportedE2E(t *testing.T) {
	c := qt.New(t)
	target := sqlServerBatchScratchDatabase(c)
	db, err := sql.Open("sqlserver", target)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	for _, statement := range []string{
		"CREATE TABLE dbo.t (id int PRIMARY KEY)",
		"CREATE ROLE app",
		"GRANT CREATE TABLE TO app",
		"GRANT EXECUTE TO app",
	} {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte("CREATE TABLE dbo.t (id int PRIMARY KEY);\nGO\nCREATE TABLE dbo.u (id int PRIMARY KEY);\nGO\n"), 0o600), qt.IsNil)
	const createTable = `permission "GRANT CREATE TABLE TO app" in the database`

	read := clirun.Run(c, clirun.Ptah, clirun.Options{}, "db", "read", "--db-url", target)
	planned := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"migrations", "generate", "--db-url", target, "--schema-file", schema, "--migrations-dir", c.TempDir(), "--name", "add_u")

	c.Assert(read.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", read.Stderr))
	c.Assert(read.Stderr, qt.Contains, createTable)
	c.Assert(read.Stderr, qt.Contains, `permission "GRANT EXECUTE TO app" in the database`)
	c.Assert(read.Stdout, qt.Not(qt.Contains), "CREATE TABLE TO")
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Contains, "CREATE TABLE [dbo].[u]")
	c.Assert(planned.Stderr, qt.Contains, createTable)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
}
