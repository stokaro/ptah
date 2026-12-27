package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/exprkey"
	"ptah.run/migration/schemadiff"
)

// generatedTotal declares items.total as a virtual column over price and qty,
// and holds it with the expression the catalog reports.
func generatedTotal(declared, held string) (*schemamodel.Database, *catalog.Database) {
	return &schemamodel.Database{
		Tables: []schemamodel.Table{{StructName: "Item", Name: "items"}},
		Fields: []schemamodel.Field{{StructName: "Item", Name: "total", Type: "NUMBER(10)", Nullable: true,
			GeneratedExpression: declared, GeneratedKind: "VIRTUAL"}},
	}, &catalog.Database{Tables: []catalog.Table{{Name: "ITEMS", Columns: []catalog.Column{{Name: "TOTAL", DataType: "NUMBER(10)", IsNullable: "YES",
		GeneratedExpression: new(held), GeneratedKind: "VIRTUAL"}}}}}
}

// TestCompareOracleExpression_NamesTheOneItCannotDecide compares a virtual
// column with no server to spell the declared expression. Oracle stores a
// rewrite, so two texts that differ in more than the spelling of names and the
// spaces may be one expression or two: the diff names the column and plans
// nothing. Two texts that differ in no more are one expression.
func TestCompareOracleExpression_NamesTheOneItCannotDecide(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		held     string
		want     []difftypes.UndecidedExpression
	}{
		{name: "another expression", declared: "price * qty * 2", held: `"PRICE"*"QTY"`, want: []difftypes.UndecidedExpression{{Name: "items.total"}}},
		{name: "parentheses the server adds", declared: "CASE WHEN qty > 0 AND qty < 10 THEN 1 ELSE 0 END",
			held: `CASE  WHEN ("QTY">0 AND "QTY"<10) THEN 1 ELSE 0 END`},
		{name: "a construct the server writes in other words", declared: "CASE WHEN qty BETWEEN 1 AND 9 THEN 1 ELSE 0 END",
			held: `CASE  WHEN ("QTY">=1 AND "QTY"<=9) THEN 1 ELSE 0 END`, want: []difftypes.UndecidedExpression{{Name: "items.total"}}},
		{name: "a literal in another case", declared: "price || 'eur'", held: `"PRICE"||'EUR'`, want: []difftypes.UndecidedExpression{{Name: "items.total"}}},
		{name: "a name in lower case", declared: `"price" * qty`, held: `"PRICE"*"QTY"`, want: []difftypes.UndecidedExpression{{Name: "items.total"}}},
		{name: "the stored spelling of names", declared: "price * qty", held: `"PRICE"*"QTY"`},
		{name: "a call", declared: "(round(Price / 3, 2))", held: `ROUND("PRICE"/3,2)`},
		{name: "a comment and a line break", declared: "price /* net */\n  * qty", held: `"PRICE"*"QTY"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := generatedTotal(test.declared, test.held)

			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "oracle", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.IsFalse)
			c.Assert(diff.UndecidedExpressions, qt.DeepEquals, test.want)
		})
	}
}

// TestCompareOracleExpression_ADevAnswerDecides compares the column with the
// spelling a dev database gave the declaration, and names it where that
// server refused the declaration.
func TestCompareOracleExpression_ADevAnswerDecides(t *testing.T) {
	tests := []struct {
		name        string
		answer      config.GeneratedExpression
		wantChanged bool
		want        []difftypes.UndecidedExpression
	}{
		{name: "the same expression", answer: config.GeneratedExpression{Expression: `"PRICE"*"QTY"`, Resolved: true}},
		{name: "another expression", answer: config.GeneratedExpression{Expression: `"PRICE"*"QTY"*2`, Resolved: true}, wantChanged: true},
		{name: "a declaration the server refused", want: []difftypes.UndecidedExpression{{Name: "items.total"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired, current := generatedTotal("price * qty * 2", `"PRICE"*"QTY"`)
			options := config.DefaultCompareOptions()
			options.GeneratedExpressions = map[string]config.GeneratedExpression{exprkey.Generated("oracle", "", "items", "total"): test.answer}
			options.Dialect = "oracle"

			diff, _, err := schemadiff.CompareReportingUndecidedAdditions(c.Context(), desired, current, options, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.HasChanges(), qt.Equals, test.wantChanged)
			c.Assert(diff.UndecidedExpressions, qt.DeepEquals, test.want)
		})
	}
}

// TestCompareExpression_AnotherEngineDecidesByTheText reports a changed
// expression on an engine that stores the text it was given, and names no
// column as undecided.
func TestCompareExpression_AnotherEngineDecidesByTheText(t *testing.T) {
	c := qt.New(t)
	desired, current := generatedTotal("price * qty * 2", "price * qty")
	current.Tables[0].Name, current.Tables[0].Columns[0].Name = "items", "total"

	diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "mysql", builtintest.Runtime())

	c.Assert(err, qt.IsNil)
	c.Assert(diff.HasChanges(), qt.IsTrue)
	c.Assert(diff.UndecidedExpressions, qt.HasLen, 0)
}

// TestCompareOracleIndex_PlansWhatTheTextsProve compares an index of one name.
// Another uniqueness, key or direction, or an expression that is certainly
// another one, is a replacement. An expression the server may have rewritten
// is no change, and the diff names the index.
func TestCompareOracleIndex_PlansWhatTheTextsProve(t *testing.T) {
	tests := []struct {
		name          string
		declared      schemamodel.Index
		wantReplaced  int
		wantUndecided []difftypes.UndecidedExpression
	}{
		{name: "the held index", declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: "UPPER(name)"}, {Name: "id", Desc: true}}}},
		{name: "unique", declared: schemamodel.Index{Unique: true, Parts: []schemamodel.IndexPart{{Expr: "UPPER(name)"}, {Name: "id", Desc: true}}}, wantReplaced: 1},
		{name: "another direction", declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: "UPPER(name)"}, {Name: "id"}}}, wantReplaced: 1},
		{name: "another function", declared: schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: "LOWER(name)"}, {Name: "id", Desc: true}}}, wantReplaced: 1},
		{
			name:          "a text the server may have rewritten",
			declared:      schemamodel.Index{Parts: []schemamodel.IndexPart{{Expr: "UPPER(TO_CHAR(name))"}, {Name: "id", Desc: true}}},
			wantUndecided: []difftypes.UndecidedExpression{{Index: true, Name: "IX on ITEMS"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.declared.StructName, test.declared.Name = "Item", "ix"
			desired := &schemamodel.Database{
				Tables:  []schemamodel.Table{{StructName: "Item", Name: "items"}},
				Fields:  []schemamodel.Field{{StructName: "Item", Name: "id", Type: "NUMBER(10)", Nullable: true}, {StructName: "Item", Name: "name", Type: "VARCHAR2(10)", Nullable: true}},
				Indexes: []schemamodel.Index{test.declared},
			}
			current := &catalog.Database{
				Tables: []catalog.Table{{Name: "ITEMS", Columns: []catalog.Column{
					{Name: "ID", DataType: "NUMBER(10)", IsNullable: "YES"}, {Name: "NAME", DataType: "VARCHAR2(10)", IsNullable: "YES"},
				}}},
				Indexes: []catalog.Index{{Name: "IX", TableName: "ITEMS", Parts: []catalog.IndexPart{{Expr: `UPPER("NAME")`}, {Name: "ID", Desc: true}}}},
			}

			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "oracle", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.IndexesAdded, qt.HasLen, test.wantReplaced)
			c.Assert(diff.IndexesRemoved, qt.HasLen, test.wantReplaced)
			c.Assert(diff.UndecidedExpressions, qt.DeepEquals, test.wantUndecided)
		})
	}
}
