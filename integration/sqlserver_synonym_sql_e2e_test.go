//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSQLServerSchemaInspectSQLReadsSynonymsBackE2E describes a database
// holding two synonyms with `ptah schema inspect --format sql`, and plans the
// description against the database it came from. The SQL reader reads each
// CREATE SYNONYM back, so the plan is empty. The description claims every
// synonym of the schema, so the same file without one of them plans its drop.
func TestSQLServerSchemaInspectSQLReadsSynonymsBackE2E(t *testing.T) {
	c := qt.New(t)
	source := sqlServerBatchScratchDatabase(c)
	db, err := sql.Open("sqlserver", source)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	for _, statement := range []string{
		"CREATE TABLE dbo.t (id int PRIMARY KEY)",
		"CREATE SYNONYM dbo.s FOR dbo.t",
		"CREATE SYNONYM dbo.gone FOR dbo.t",
	} {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	const gone = "CREATE SYNONYM [dbo].[gone] FOR [dbo].[t];\nGO\n"
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", source, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains, gone)
	whole := filepath.Join(c.TempDir(), "inspected.sql")
	c.Assert(os.WriteFile(whole, []byte(inspected.Stdout), 0o600), qt.IsNil)
	partial := filepath.Join(c.TempDir(), "without_gone.sql")
	c.Assert(os.WriteFile(partial, []byte(strings.Replace(inspected.Stdout, gone, "", 1)), 0o600), qt.IsNil)

	same := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", source, "--schema-file", whole)
	dropped := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", source, "--schema-file", partial)

	c.Assert(same.ExitCode, qt.Equals, 0,
		qt.Commentf("description:\n%s\nstdout:\n%s\nstderr:\n%s", inspected.Stdout, same.Stdout, same.Stderr))
	c.Assert(same.Stdout, qt.Contains, "Safety: no executable migration statements")
	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(dropped.Stdout, qt.Contains, "DROP SYNONYM IF EXISTS [dbo].[gone];")
	c.Assert(dropped.Stdout, qt.Not(qt.Contains), "[dbo].[s];")
}
