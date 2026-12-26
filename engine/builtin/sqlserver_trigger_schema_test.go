package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
)

// TestRenderTrigger_SQLServerNamesTheSchemaOfTheTable writes a trigger with the
// schema of its table. SQL Server looks an unqualified name up in the login's
// default schema: DROP TRIGGER [audit] for a trigger of app.t drops dbo.audit
// where another table has one, and CREATE OR ALTER TRIGGER [audit] ON [app].[t]
// is refused beside it. A name that carries its schema keeps it, and a table
// written without one leaves the trigger to the default schema as well.
func TestRenderTrigger_SQLServerNamesTheSchemaOfTheTable(t *testing.T) {
	create := func(name, table string) *ast.CreateTriggerNode {
		return ast.NewCreateTrigger(name, table).SetTiming("AFTER").SetEvent("INSERT").SetForEach("STATEMENT").SetBody("BEGIN SELECT 1; END")
	}
	tests := []struct {
		name string
		node ast.Node
		want string
	}{
		{name: "create on a table of a schema", node: create("audit", "app.t"), want: "CREATE TRIGGER [app].[audit] ON [app].[t] AFTER INSERT AS BEGIN SELECT 1; END;\n"},
		{name: "create or alter on a table of a schema", node: create("audit", "app.t").SetReplace(), want: "CREATE OR ALTER TRIGGER [app].[audit] ON [app].[t] AFTER INSERT AS BEGIN SELECT 1; END;\n"},
		{name: "create on a table without a schema", node: create("audit", "t"), want: "CREATE TRIGGER [audit] ON [t] AFTER INSERT AS BEGIN SELECT 1; END;\n"},
		{name: "create with a name that carries its schema", node: create("app.audit", "t"), want: "CREATE TRIGGER [app].[audit] ON [t] AFTER INSERT AS BEGIN SELECT 1; END;\n"},
		{name: "drop on a table of a schema", node: ast.NewDropTrigger("audit", "app.t"), want: "DROP TRIGGER [app].[audit];\n"},
		{name: "drop if it exists on a table of a schema", node: ast.NewDropTrigger("audit", "app.t").SetIfExists(), want: "DROP TRIGGER IF EXISTS [app].[audit];\n"},
		{name: "drop on a table of a quoted schema", node: ast.NewDropTrigger("audit", `"my.app".t`), want: "DROP TRIGGER [my.app].[audit];\n"},
		{name: "drop on a table without a schema", node: ast.NewDropTrigger("audit", "t"), want: "DROP TRIGGER [audit];\n"},
		{name: "drop with a name that carries its schema", node: ast.NewDropTrigger("app.audit", "t"), want: "DROP TRIGGER [app].[audit];\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			sql, err := builtin.RenderSQL(platform.SQLServer, test.node)

			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Equals, test.want)
		})
	}
}
