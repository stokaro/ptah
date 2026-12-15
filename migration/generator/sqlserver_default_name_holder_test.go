package generator_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
)

// heldDefaultNamedLikeACheck holds u, whose column m has the default 0 named
// t_n_check, and t with a column n and no CHECK.
func heldDefaultNamedLikeACheck() *catalog.Database {
	return &catalog.Database{Tables: []catalog.Table{
		{Name: "u", Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "m", DataType: "int", IsNullable: "YES", ColumnDefault: new("0"), DefaultConstraintName: "t_n_check"},
		}},
		{Name: "t", Columns: []catalog.Column{
			{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
			{Name: "n", DataType: "int", IsNullable: "YES"},
		}},
	}}
}

// checkTakingTheDefaultName declares u with the default of m set to value,
// none where value is empty, and t with a CHECK nobody named on n, which
// takes t_n_check.
func checkTakingTheDefaultName(value string) *schemamodel.Database {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "U", Name: "u", PrimaryKey: []string{"id"}}, {StructName: "T", Name: "t", PrimaryKey: []string{"id"}}},
		Fields: []schemamodel.Field{
			{StructName: "U", Name: "id", Type: "INT", Primary: true},
			{StructName: "U", Name: "m", Type: "INT", Nullable: true, Default: value, DefaultSet: value != ""},
			{StructName: "T", Name: "id", Type: "INT", Primary: true},
			{StructName: "T", Name: "n", Type: "INT", Nullable: true, Check: "n > 0"},
		},
	}
}

// renderedConstraintStatements are the statements of the SQL Server rendering of
// nodes that add or drop a constraint or a default, in order.
func renderedConstraintStatements(c *qt.C, nodes []ast.Node) []string {
	c.Helper()
	sql := must.Must(builtin.RenderSQLWithCapabilities(platform.SQLServer, capability.ForDialect(platform.SQLServer), nodes...))
	var statements []string
	for statement := range strings.SplitSeq(sql, "\n") {
		if strings.Contains(statement, "CONSTRAINT") || strings.Contains(statement, "DEFAULT") {
			statements = append(statements, statement)
		}
	}
	return statements
}

// dropDefaultOfM is the batch that drops the default of u.m under whatever
// name it holds when the batch runs.
const dropDefaultOfM = `EXEC sp_executesql N'DECLARE @drop nvarchar(max) = (SELECT N''ALTER TABLE [u] DROP CONSTRAINT '' + ` +
	`QUOTENAME(dc.name) FROM sys.default_constraints AS dc WHERE dc.parent_object_id = OBJECT_ID(N''[u]'') AND ` +
	`dc.parent_column_id = COLUMNPROPERTY(dc.parent_object_id, N''m'', ''ColumnId'')); EXEC (@drop);'`

// TestSQLServerRollbackDropsACheckBeforeTheDefaultItsNameComesFrom_HappyPath
// drops or changes the default of u.m, named t_n_check, and adds a CHECK
// nobody named on t.n, which takes t_n_check. The up drops the default before
// it adds the CHECK. The rollback drops the CHECK before it adds the default
// back under t_n_check: added first, the default fails with error 2714 while
// the CHECK holds the name (stokaro/ptah#7467).
func TestSQLServerRollbackDropsACheckBeforeTheDefaultItsNameComesFrom_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		forward  []string
		rollback []string
	}{
		{
			name:  "the default dropped",
			value: "",
			forward: []string{
				dropDefaultOfM + ";",
				"ALTER TABLE [t] ADD CONSTRAINT [t_n_check] CHECK (n > 0);",
			},
			rollback: []string{
				"ALTER TABLE [t] DROP CONSTRAINT IF EXISTS [t_n_check];",
				strings.TrimSuffix(dropDefaultOfM, "'") + " ALTER TABLE [u] ADD CONSTRAINT [t_n_check] DEFAULT 0 FOR [m];';",
			},
		},
		{
			name:  "the default changed to one nobody named",
			value: "1",
			forward: []string{
				strings.TrimSuffix(dropDefaultOfM, "'") + " ALTER TABLE [u] ADD DEFAULT 1 FOR [m];';",
				"ALTER TABLE [t] ADD CONSTRAINT [t_n_check] CHECK (n > 0);",
			},
			rollback: []string{
				"ALTER TABLE [t] DROP CONSTRAINT IF EXISTS [t_n_check];",
				strings.TrimSuffix(dropDefaultOfM, "'") + " ALTER TABLE [u] ADD CONSTRAINT [t_n_check] DEFAULT 0 FOR [m];';",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			plan := planBothWays(c, platform.SQLServer, checkTakingTheDefaultName(test.value), heldDefaultNamedLikeACheck())

			c.Assert(renderedConstraintStatements(c, plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(renderedConstraintStatements(c, plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}

// TestSQLServerCheckDroppedBeforeADefaultTakesItsName_HappyPath renames the
// default of u.m from df_m to x and drops the CHECK x of the same table. The
// up drops the CHECK before the rename, and the rollback renames the default
// back before it adds the CHECK. Renamed first, the default fails with error
// 2714 while the CHECK holds the name, and the DROP CONSTRAINT [x] that
// follows would name the default (stokaro/ptah#7467).
func TestSQLServerCheckDroppedBeforeADefaultTakesItsName_HappyPath(t *testing.T) {
	c := qt.New(t)
	current := heldDefaultNamedLikeACheck()
	current.Tables[0].Columns[1].DefaultConstraintName = "df_m"
	current.Constraints = []catalog.Constraint{{Name: "x", TableName: "u", Type: "CHECK", CheckClause: new("m > 0")}}
	desired := checkTakingTheDefaultName("0")
	desired.Fields[1].DefaultConstraintName = "x"
	desired.Fields[3].Check = ""

	plan := planBothWays(c, platform.SQLServer, desired, current)

	render := func(nodes []ast.Node) []string {
		sql := must.Must(builtin.RenderSQLWithCapabilities(platform.SQLServer, capability.ForDialect(platform.SQLServer), nodes...))
		return slices.DeleteFunc(strings.Split(sql, "\n"), func(line string) bool { return line == "" || strings.HasPrefix(line, "--") })
	}
	c.Assert(render(plan.Forward.Nodes), qt.DeepEquals, []string{
		"ALTER TABLE [u] DROP CONSTRAINT IF EXISTS [x];",
		"EXEC sp_rename N'[df_m]', N'x', N'OBJECT';",
	})
	c.Assert(render(plan.Reverse.Nodes), qt.DeepEquals, []string{
		"EXEC sp_rename N'[x]', N'df_m', N'OBJECT';",
		"ALTER TABLE [u] ADD CONSTRAINT [x] CHECK (m > 0);",
	})
}
