package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// defaultBesideASynonym is the catalog of u and of t with columns, beside a
// synonym df_x, and a declaration that drops the synonym and gives t a column
// n with the DEFAULT 0 named df_x.
func defaultBesideASynonym(columns ...catalog.Column) (*schemamodel.Database, *catalog.Database) {
	current := keyedTables("u")
	current.Tables = append(current.Tables, catalog.Table{Name: "t", Columns: columns})
	current.FeatureObjects = must.Must(schemaext.NewObjects(observedSynonyms([2]string{"dbo", "df_x"})...))
	desired := synonymsOf(keyedDeclaration("u", "t"))
	desired.Fields[3] = schemamodel.Field{StructName: "t", Name: "n", Type: "int", Nullable: true, Default: "0", DefaultSet: true, DefaultConstraintName: "df_x"}
	return desired, current
}

// TestSQLServerDefaultOfAHeldColumnTakingTheNameOfASynonym_HappyPath gives n,
// a column t holds without a default, a DEFAULT named df_x while the plan
// drops a synonym df_x (q8b). A DEFAULT is a constraint of its own on SQL
// Server, so the synonym goes first, and the rollback creates it again after
// the default is gone. Measured on SQL Server 2025, ADD CONSTRAINT df_x
// DEFAULT 0 FOR n fails with error 2714 beside the synonym.
func TestSQLServerDefaultOfAHeldColumnTakingTheNameOfASynonym_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := defaultBesideASynonym(
		catalog.Column{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
		catalog.Column{Name: "n", DataType: "int", IsNullable: "YES"},
	)

	plan := planBothWays(c, platform.SQLServer, desired, current)

	c.Assert(objectStatements(plan.Forward.Nodes), qt.DeepEquals, []string{"drop synonym dbo.df_x", "set default n"})
	c.Assert(objectStatements(plan.Reverse.Nodes), qt.DeepEquals, []string{"drop default n", "create synonym dbo.df_x"})
}

// TestSQLServerDefaultOfAnAddedColumnTakingTheNameOfASynonym_HappyPath adds
// n to t with a DEFAULT named df_x while the plan drops a synonym df_x (q8a).
// The synonym goes first. Measured on SQL Server 2025, ADD n int CONSTRAINT
// df_x DEFAULT 0 fails with error 2714 beside the synonym. Only the forward
// plan is asserted: the SQL Server planner refuses the DROP COLUMN its
// rollback would need.
func TestSQLServerDefaultOfAnAddedColumnTakingTheNameOfASynonym_HappyPath(t *testing.T) {
	c := qt.New(t)
	desired, current := defaultBesideASynonym(catalog.Column{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true})
	runtime := builtintest.Runtime()
	diff := must.Must(schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current,
		catalog.ServerInfo{Dialect: platform.SQLServer, Capabilities: capability.ForDialect(platform.SQLServer)}, nil, runtime))

	nodes, err := planner.GenerateSchemaDiffAST(c.Context(), runtime, diff, platform.SQLServer)

	c.Assert(err, qt.IsNil)
	c.Assert(objectStatements(nodes), qt.DeepEquals, []string{"drop synonym dbo.df_x", "add column n"})
}

// TestSQLServerDefaultRenamedToTheNameOfASynonym_HappyPath renames the DEFAULT
// of n, a column t holds, to df_x while the plan drops a synonym df_x. The
// rename takes the name, so the synonym goes first, and the rollback gives the
// default its old name back before it creates the synonym. Measured on SQL
// Server 2022, sp_rename to df_x fails with error 15335 beside the synonym. A
// default that takes a name no synonym holds is renamed where it stands.
func TestSQLServerDefaultRenamedToTheNameOfASynonym_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		forward  []string
		rollback []string
	}{
		{
			name: "the synonym's name", declared: "df_x",
			forward:  []string{"drop synonym dbo.df_x", "rename df_old to df_x"},
			rollback: []string{"rename df_x to df_old", "create synonym dbo.df_x"},
		},
		{
			name: "another name", declared: "df_new",
			forward:  []string{"rename df_old to df_new", "drop synonym dbo.df_x"},
			rollback: []string{"rename df_new to df_old", "create synonym dbo.df_x"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := defaultBesideASynonym(
				catalog.Column{Name: "id", DataType: "int", IsNullable: "NO", IsPrimaryKey: true},
				catalog.Column{Name: "n", DataType: "int", IsNullable: "YES", ColumnDefault: new("0"), DefaultConstraintName: "df_old"},
			)
			desired.Fields[3].DefaultConstraintName = test.declared

			plan := planBothWays(c, platform.SQLServer, desired, current)

			c.Assert(objectStatements(plan.Forward.Nodes), qt.DeepEquals, test.forward)
			c.Assert(objectStatements(plan.Reverse.Nodes), qt.DeepEquals, test.rollback)
		})
	}
}
