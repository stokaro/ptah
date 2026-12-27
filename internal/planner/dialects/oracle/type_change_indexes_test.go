package oracle_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	oracleplanner "ptah.run/internal/planner/dialects/oracle"
)

// typeChange changes the type of T.V, removes the index I1 of T and I9 of
// another table, and replaces I2 of T.
func typeChange() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{TableName: "T", ColumnsModified: []difftypes.ColumnDiff{{
			ColumnName: "V", Changes: map[string]string{"type": "VARCHAR2(10) -> VARCHAR2(20)"},
			Desired: schemamodel.Field{Name: "V", Type: "VARCHAR2(20)"},
		}}}},
		IndexesRemoved: []difftypes.IndexRef{{Name: "I1", TableName: "T"}, {Name: "I2", TableName: "T"}, {Name: "I9", TableName: "OTHER"}},
		IndexesAdded:   difftypes.IndexChanges{{TableName: "T", Index: schemamodel.Index{Name: "I2", TableName: "T", Fields: []string{"A"}}}},
	}
}

func plannedStatements(c *qt.C, diff *difftypes.SchemaDiff) []string {
	c.Helper()
	nodes, err := oracleplanner.New().GenerateMigrationAST(c.Context(), must.Must(builtin.New()), diff)
	c.Assert(err, qt.IsNil)
	sql, err := builtin.RenderSQL("oracle", nodes...)
	c.Assert(err, qt.IsNil)
	return slices.DeleteFunc(statementsOf(sql), func(line string) bool { return strings.HasPrefix(line, "--") })
}

// Oracle keeps the type of a column while an index has an expression over it,
// and answers ORA-30556 to the MODIFY. So an index the plan removes or replaces
// goes ahead of the type change, and comes back after it.
func TestPlanner_OracleDropsAnIndexAheadOfATypeChange(t *testing.T) {
	c := qt.New(t)

	c.Assert(plannedStatements(c, typeChange()), qt.DeepEquals, []string{
		"DROP INDEX IF EXISTS I1;",
		"DROP INDEX IF EXISTS I2;",
		"ALTER TABLE T MODIFY (V VARCHAR2(20));",
		"CREATE INDEX I2 ON T (A);",
		"DROP INDEX IF EXISTS I9;",
	})
}

// An index over columns alone does not hold a type, and leaves where it does
// without the change.
func TestPlanner_OracleKeepsAnIndexOverColumnsInItsPlace(t *testing.T) {
	c := qt.New(t)
	diff := typeChange()
	diff.TablesModified[0].Current = schemacapture.TableObservation{Table: catalog.Table{Name: "T"}, Indexes: []catalog.Index{
		{Name: "I1", TableName: "T", Parts: []catalog.IndexPart{{Name: "A"}}},
		{Name: "I2", TableName: "T", Parts: []catalog.IndexPart{{Expr: `UPPER("V")`}, {Name: "A"}}},
	}}

	c.Assert(plannedStatements(c, diff), qt.DeepEquals, []string{
		"DROP INDEX IF EXISTS I2;",
		"ALTER TABLE T MODIFY (V VARCHAR2(20));",
		"CREATE INDEX I2 ON T (A);",
		"DROP INDEX IF EXISTS I1;",
		"DROP INDEX IF EXISTS I9;",
	})
}

// A change that leaves the type alone needs no such order.
func TestPlanner_OracleKeepsTheIndexOrderWithoutATypeChange(t *testing.T) {
	c := qt.New(t)
	diff := typeChange()
	diff.TablesModified[0].ColumnsModified[0].Changes = map[string]string{"default": " -> 'x'"}
	diff.TablesModified[0].ColumnsModified[0].Desired.Default = "x"

	c.Assert(plannedStatements(c, diff), qt.DeepEquals, []string{
		"ALTER TABLE T MODIFY (V VARCHAR2(20) DEFAULT 'x');",
		"DROP INDEX IF EXISTS I2;",
		"CREATE INDEX I2 ON T (A);",
		"DROP INDEX IF EXISTS I1;",
		"DROP INDEX IF EXISTS I9;",
	})
}
