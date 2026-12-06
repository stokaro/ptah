//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSQLServerSchemaInspectSQLReadsExtendedPropertiesBackE2E describes a
// database holding extended properties on the database, a schema, a table and
// a column, and a table comment, with `ptah schema inspect --format sql`, and
// plans the description against the database it came from. The SQL reader
// reads each sp_addextendedproperty call back, the comment as the table's
// comment, so the plan is empty. The description claims every extended
// property, so the same file without one of them plans its drop.
func TestSQLServerSchemaInspectSQLReadsExtendedPropertiesBackE2E(t *testing.T) {
	c := qt.New(t)
	source := sqlServerBatchScratchDatabase(c)
	sqlServerExecAll(c, source,
		"CREATE TABLE dbo.t (id int PRIMARY KEY, email nvarchar(100))",
		"EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'the table', "+
			"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N't'",
		"EXEC sp_addextendedproperty @name = N'owner', @value = N'team', "+
			"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N't'",
		"EXEC sp_addextendedproperty @name = N'classification', @value = N'pii', "+
			"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N't', @level2type = N'COLUMN', @level2name = N'email'",
		"EXEC sp_addextendedproperty @name = N'tier', @value = N'gold', @level0type = N'SCHEMA', @level0name = N'dbo'",
		"EXEC sp_addextendedproperty @name = N'deployment_tier', @value = N'production'",
	)
	inspected := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "inspect", "--db-url", source, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	gone := regexp.MustCompile(`(?m)^EXEC sp_addextendedproperty @name = N'owner'.*\n`).FindString(inspected.Stdout)
	c.Assert(gone, qt.Not(qt.Equals), "", qt.Commentf("description:\n%s", inspected.Stdout))
	whole := filepath.Join(c.TempDir(), "inspected.sql")
	c.Assert(os.WriteFile(whole, []byte(inspected.Stdout), 0o600), qt.IsNil)
	partial := filepath.Join(c.TempDir(), "without_owner.sql")
	c.Assert(os.WriteFile(partial, []byte(strings.Replace(inspected.Stdout, gone, "", 1)), 0o600), qt.IsNil)

	same := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", source, "--schema-file", whole)
	dropped := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", source, "--schema-file", partial)

	c.Assert(same.ExitCode, qt.Equals, 0,
		qt.Commentf("description:\n%s\nstdout:\n%s\nstderr:\n%s", inspected.Stdout, same.Stdout, same.Stderr))
	c.Assert(same.Stdout, qt.Contains, "Safety: no executable migration statements")
	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(dropped.Stdout, qt.Contains, "EXEC sp_dropextendedproperty @name = N'owner'")
	c.Assert(dropped.Stdout, qt.Not(qt.Contains), "@name = N'classification'")
	c.Assert(dropped.Stdout, qt.Not(qt.Contains), "MS_Description")
}
