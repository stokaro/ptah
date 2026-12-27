package oraclecomparison_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/oraclecomparison"
)

// TestIndexDefinitions_KeepsAnUnchangedIndex reads a declared index against
// the one the catalog reports for it, where the names are in upper case and an
// expression is in the server's spelling.
func TestIndexDefinitions_KeepsAnUnchangedIndex(t *testing.T) {
	tests := []struct {
		name     string
		declared schemamodel.Index
		reported catalog.Index
	}{
		{
			name:     "columns without parts",
			declared: schemamodel.Index{Fields: []string{"a", "b"}},
			reported: catalog.Index{Columns: []string{"A", "B"}},
		},
		{
			name:     "a direction and uniqueness",
			declared: schemamodel.Index{Unique: true, Parts: []schemamodel.IndexPart{{Name: "a", Desc: true}, {Name: "b"}}},
			reported: catalog.Index{IsUnique: true, Parts: []catalog.IndexPart{{Name: "A", Desc: true}, {Name: "B"}}},
		},
		{
			name:     "columns written as expressions",
			declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: `"A"`, Desc: true}, {Expr: `"mC"`}, {Expr: "b"}}},
			reported: catalog.Index{Parts: []catalog.IndexPart{{Name: "A", Desc: true}, {Name: `"mC"`}, {Name: "B"}}},
		},
		{
			name:     "an expression",
			declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: "UPPER(b)", Desc: true}, {Name: "id"}}},
			reported: catalog.Index{Parts: []catalog.IndexPart{{Expr: `UPPER("B")`, Desc: true}, {Name: "ID"}}},
		},
		{
			name:     "a CASE the server reduced to a column",
			declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: "CASE WHEN 1 = 1 THEN a END", Desc: true}}},
			reported: catalog.Index{Parts: []catalog.IndexPart{{Name: "A", Desc: true}}},
		},
		{
			name:     "an expression the texts do not settle",
			declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: "CASE WHEN a IN (1, 2) THEN 1 END"}}},
			reported: catalog.Index{Parts: []catalog.IndexPart{{Expr: `CASE "A" WHEN 1 THEN 1 WHEN 2 THEN 1 END`}}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			changed := oraclecomparison.IndexDefinitions{}.DefinitionChanged(test.declared, test.reported, identifier.ForDialect("oracle"))
			c.Assert(changed, qt.IsFalse)
		})
	}
}

// TestIndexDefinitions_ReportsAnExpressionOverADescendingColumn takes a
// descending key over a column for another key than an expression of it, and
// than a CASE over another column.
func TestIndexDefinitions_ReportsAnExpressionOverADescendingColumn(t *testing.T) {
	for _, declared := range []string{"a + 1", "UPPER(a)", "CASE WHEN c = 1 THEN c END"} {
		t.Run(declared, func(t *testing.T) {
			c := qt.New(t)
			changed := oraclecomparison.IndexDefinitions{}.DefinitionChanged(
				schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: declared, Desc: true}}},
				catalog.Index{Parts: []catalog.IndexPart{{Name: "A", Desc: true}}},
				identifier.ForDialect("oracle"))
			c.Assert(changed, qt.IsTrue)
		})
	}
}

// TestIndexDefinitions_ReportsAnotherDefinition reads an index of the same
// name with another uniqueness, key, order, direction or expression.
func TestIndexDefinitions_ReportsAnotherDefinition(t *testing.T) {
	held := catalog.Index{Parts: []catalog.IndexPart{{Name: "A"}, {Expr: `UPPER("B")`}}}
	tests := []struct {
		name     string
		declared schemamodel.Index
	}{
		{name: "unique", declared: schemamodel.Index{Unique: true, Parts: []schemamodel.IndexPart{{Name: "a"}, {Expr: "UPPER(b)"}}}},
		{name: "a key less", declared: schemamodel.Index{Fields: []string{"a"}}},
		{name: "another column", declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Name: "c"}, {Expr: "UPPER(b)"}}}},
		{name: "a quoted column of another name", declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Name: `"a"`}, {Expr: "UPPER(b)"}}}},
		{name: "a column in quotes in another case", declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: `"a"`}, {Expr: "UPPER(b)"}}}},
		{name: "another order", declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: "UPPER(b)"}, {Name: "a"}}}},
		{name: "another direction", declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Name: "a", Desc: true}, {Expr: "UPPER(b)"}}}},
		{name: "a column for an expression", declared: schemamodel.Index{Fields: []string{"a", "b"}}},
		{name: "another expression", declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Name: "a"}, {Expr: "LOWER(b)"}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			changed := oraclecomparison.IndexDefinitions{}.DefinitionChanged(test.declared, held, identifier.ForDialect("oracle"))
			c.Assert(changed, qt.IsTrue)
		})
	}
}
