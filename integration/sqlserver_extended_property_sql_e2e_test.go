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

// sqlServerOrdersComment is the table comment of the orders table, as the
// server takes it and as a schema file writes it.
const sqlServerOrdersComment = "EXEC sp_addextendedproperty @name = N'MS_Description', @value = N'order rows', " +
	"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N'orders'"

// sqlServerUndeclaredPropertySchemas are SQL Server schema files that declare
// no extended property, each with the comment the database holds, which the
// file states as well: one with no call at all on a table with no comment,
// and one whose only call is the table comment.
var sqlServerUndeclaredPropertySchemas = []struct {
	name    string
	comment []string
	schema  string
}{
	{
		name:   "no call",
		schema: "CREATE TABLE dbo.orders (id int NOT NULL PRIMARY KEY, email nvarchar(100) NULL);\nCREATE VIEW dbo.v_orders AS SELECT id FROM dbo.orders;\n",
	},
	{
		name:    "a comment only",
		comment: []string{sqlServerOrdersComment},
		schema: "CREATE TABLE dbo.orders (id int NOT NULL PRIMARY KEY, email nvarchar(100) NULL);\nCREATE VIEW dbo.v_orders AS SELECT id FROM dbo.orders;\n" +
			sqlServerOrdersComment + ";\n",
	},
}

// TestSQLServerMigrationsPlanLeavesPropertiesASQLSchemaDoesNotDeclareE2E plans
// each schema file against a database that holds extended properties on the
// database, a table and a column, and the diagram property SQL Server
// Management Studio stores on a view. A file that declares no property claims
// nothing about them, so the plan is empty rather than a drop of each
// property the database holds.
func TestSQLServerMigrationsPlanLeavesPropertiesASQLSchemaDoesNotDeclareE2E(t *testing.T) {
	for _, test := range sqlServerUndeclaredPropertySchemas {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			source := sqlServerBatchScratchDatabase(c)
			sqlServerExecAll(c, source,
				"CREATE TABLE dbo.orders (id int NOT NULL PRIMARY KEY, email nvarchar(100) NULL)",
				"CREATE VIEW dbo.v_orders AS SELECT id FROM dbo.orders",
				"EXEC sp_addextendedproperty @name = N'retention', @value = N'90d', "+
					"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N'orders'",
				"EXEC sp_addextendedproperty @name = N'classification', @value = N'pii', "+
					"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'TABLE', @level1name = N'orders', @level2type = N'COLUMN', @level2name = N'email'",
				"EXEC sp_addextendedproperty @name = N'deployment_tier', @value = N'production'",
				"EXEC sp_addextendedproperty @name = N'MS_DiagramPaneCount', @value = 1, "+
					"@level0type = N'SCHEMA', @level0name = N'dbo', @level1type = N'VIEW', @level1name = N'v_orders'",
			)
			sqlServerExecAll(c, source, test.comment...)
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(test.schema), 0o600), qt.IsNil)

			planned := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "plan", "--db-url", source, "--schema-file", file)

			c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
			c.Assert(planned.Stdout, qt.Contains, "Safety: no executable migration statements")
			c.Assert(planned.Stdout, qt.Not(qt.Contains), "sp_dropextendedproperty")
		})
	}
}
