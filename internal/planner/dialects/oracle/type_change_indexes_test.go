package oracle_test

import (
	"maps"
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

// typeChange changes the type of T.V, removes the indexes I1 and I3 of T and I9
// of another table, and replaces I2 of T. The read found I1 and I2 over V.
func typeChange() *difftypes.SchemaDiff {
	return &difftypes.SchemaDiff{
		TablesModified: []difftypes.TableDiff{{TableName: "T", ColumnsModified: []difftypes.ColumnDiff{{
			ColumnName: "V", Changes: map[string]string{"type": "VARCHAR2(10) -> VARCHAR2(20)"},
			Desired: schemamodel.Field{Name: "V", Type: "VARCHAR2(20)"},
		}}, Current: heldIndexes(map[string][]catalog.IndexPart{
			"I1": {{Expr: `UPPER("V")`}}, "I2": {{Name: "V"}, {Expr: "1"}}, "I3": {{Expr: `UPPER("A")`}},
		})}},
		IndexesRemoved: []difftypes.IndexRef{{Name: "I1", TableName: "T"}, {Name: "I2", TableName: "T"}, {Name: "I3", TableName: "T"}, {Name: "I9", TableName: "OTHER"}},
		IndexesAdded:   difftypes.IndexChanges{{TableName: "T", Index: schemamodel.Index{Name: "I2", TableName: "T", Fields: []string{"A"}}}},
	}
}

// heldIndexes is what the read found of T: the indexes named, over their keys.
func heldIndexes(keys map[string][]catalog.IndexPart) schemacapture.TableObservation {
	held := schemacapture.TableObservation{Table: catalog.Table{Name: "T"}}
	for _, name := range slices.Sorted(maps.Keys(keys)) {
		held.Indexes = append(held.Indexes, catalog.Index{Name: name, TableName: "T", Parts: keys[name]})
	}
	return held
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
// goes ahead of the type change, and comes back after it. An index over another
// column stays: if the MODIFY fails for the rows of the table, it is still there.
func TestPlanner_OracleDropsAnIndexAheadOfATypeChange(t *testing.T) {
	c := qt.New(t)

	c.Assert(plannedStatements(c, typeChange()), qt.DeepEquals, []string{
		"DROP INDEX IF EXISTS I1;",
		"DROP INDEX IF EXISTS I2;",
		"ALTER TABLE T MODIFY (V VARCHAR2(20));",
		"CREATE INDEX I2 ON T (A);",
		"DROP INDEX IF EXISTS I3;",
		"DROP INDEX IF EXISTS I9;",
	})
}

// TestPlanner_OracleIndexesThatHoldAType names the keys that keep the type of V.
// Each was measured on Oracle Free 23.26 with a MODIFY of the column.
func TestPlanner_OracleIndexesThatHoldAType(t *testing.T) {
	tests := []struct {
		name  string
		keys  []catalog.IndexPart
		ahead bool
	}{
		{name: "the column", keys: []catalog.IndexPart{{Name: "V"}}},
		{name: "an expression over another column", keys: []catalog.IndexPart{{Expr: `UPPER("A")`}}},
		{name: "a text that reads like the column", keys: []catalog.IndexPart{{Expr: `"A"||'V'`}}},
		{name: "no keys read"},
		{name: "an expression", keys: []catalog.IndexPart{{Expr: `UPPER("V")`}}, ahead: true},
		{name: "an expression as a declaration writes it", keys: []catalog.IndexPart{{Expr: "upper(v)"}}, ahead: true},
		{name: "the column in descending order", keys: []catalog.IndexPart{{Name: "V", Desc: true}}, ahead: true},
		{name: "the column beside an expression", keys: []catalog.IndexPart{{Name: "V"}, {Expr: `UPPER("A")`}}, ahead: true},
		{name: "a virtual column over it", keys: []catalog.IndexPart{{Name: "TOTAL", StoredExpr: `"V"||"A"`}}, ahead: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			diff := typeChange()
			diff.IndexesRemoved, diff.IndexesAdded = diff.IndexesRemoved[:1], nil
			diff.TablesModified[0].Current = heldIndexes(map[string][]catalog.IndexPart{"I1": test.keys})

			statements := plannedStatements(c, diff)

			c.Assert(statements, qt.HasLen, 2)
			c.Assert(statements[0] == "DROP INDEX IF EXISTS I1;", qt.Equals, test.ahead)
		})
	}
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
		"DROP INDEX IF EXISTS I3;",
		"DROP INDEX IF EXISTS I9;",
	})
}
