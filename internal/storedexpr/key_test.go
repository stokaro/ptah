package storedexpr_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/storedexpr"
)

// TestCompareKeys pairs a declared key with the one the reader gives for it.
// The held keys are what Oracle 23.26.4 lists.
func TestCompareKeys(t *testing.T) {
	const same, different, undecided = storedexpr.Same, storedexpr.Different, storedexpr.Undecided
	tests := []struct {
		name     string
		declared schemamodel.IndexPart
		held     catalog.IndexPart
		want     storedexpr.Verdict
	}{
		{name: "a column", declared: schemamodel.IndexPart{Name: "a"}, held: catalog.IndexPart{Name: "A"}, want: same},
		{name: "a column in quotes", declared: schemamodel.IndexPart{Name: `"mC"`}, held: catalog.IndexPart{Name: `"mC"`}, want: same},
		{name: "another column", declared: schemamodel.IndexPart{Name: "a"}, held: catalog.IndexPart{Name: "B"}, want: different},
		{name: "another direction", declared: schemamodel.IndexPart{Name: "a", Desc: true}, held: catalog.IndexPart{Name: "A"}, want: different},
		{name: "a column with a time zone", declared: schemamodel.IndexPart{Name: "tz"}, held: catalog.IndexPart{Name: "TZ", StoredExpr: `SYS_EXTRACT_UTC("TZ")`}, want: same},
		{name: "its stored spelling", declared: schemamodel.IndexPart{Expr: "SYS_EXTRACT_UTC(tz)"}, held: catalog.IndexPart{Name: "TZ", StoredExpr: `SYS_EXTRACT_UTC("TZ")`}, want: same},
		{name: "a call the author wrote around the column", declared: schemamodel.IndexPart{Name: "ts"}, held: catalog.IndexPart{Expr: `SYS_EXTRACT_UTC("TS")`}, want: different},
		{name: "a format the author wrote", declared: schemamodel.IndexPart{Name: "d"}, held: catalog.IndexPart{Expr: `TO_CHAR("D",'YYYY-MM')`}, want: different},
		{name: "a sort the author wrote", declared: schemamodel.IndexPart{Name: "b"}, held: catalog.IndexPart{Expr: `NLSSORT("B",'nls_sort=''BINARY_CI''')`}, want: different},
		{name: "a column with a letter outside ASCII", declared: schemamodel.IndexPart{Name: "höhe"}, held: catalog.IndexPart{Name: "HÖHE"}, want: same},
		{name: "such a column in an expression", declared: schemamodel.IndexPart{Expr: "NVL(höhe, 0)"}, held: catalog.IndexPart{Expr: `NVL("HÖHE",0)`}, want: same},
		{name: "such a column in quotes", declared: schemamodel.IndexPart{Expr: `NVL("höhe", 0)`}, held: catalog.IndexPart{Expr: `NVL("HÖHE",0)`}, want: different},
		{name: "a function the author wrote", declared: schemamodel.IndexPart{Name: "b"}, held: catalog.IndexPart{Expr: `UPPER("B")`}, want: different},
		{name: "an operator the author wrote", declared: schemamodel.IndexPart{Name: "a"}, held: catalog.IndexPart{Expr: `ABS("A"+1)`}, want: different},
		{name: "the expression of a virtual column", declared: schemamodel.IndexPart{Expr: "price * qty"}, held: catalog.IndexPart{Name: "TOTAL", StoredExpr: `"PRICE"*"QTY"`}, want: same},
		{name: "a virtual column", declared: schemamodel.IndexPart{Name: "total"}, held: catalog.IndexPart{Name: "TOTAL", StoredExpr: `"PRICE"*"QTY"`}, want: same},
		{name: "another expression than the virtual column's", declared: schemamodel.IndexPart{Expr: "price + qty"}, held: catalog.IndexPart{Name: "TOTAL", StoredExpr: `"PRICE"*"QTY"`}, want: different},
		{name: "a number", declared: schemamodel.IndexPart{Name: "1"}, held: catalog.IndexPart{Expr: "1"}, want: same},
		{name: "a number written another way", declared: schemamodel.IndexPart{Name: "1.50"}, held: catalog.IndexPart{Expr: "1.5"}, want: same},
		{name: "a negative number", declared: schemamodel.IndexPart{Expr: "-1"}, held: catalog.IndexPart{Expr: "(-1)"}, want: same},
		{name: "another number", declared: schemamodel.IndexPart{Name: "1"}, held: catalog.IndexPart{Expr: "2"}, want: different},
		{name: "a column named by a number", declared: schemamodel.IndexPart{Name: "1"}, held: catalog.IndexPart{Name: "1"}, want: same},
		{name: "NULL", declared: schemamodel.IndexPart{Name: "NULL"}, held: catalog.IndexPart{Expr: "NULL"}, want: same},
		{name: "a text", declared: schemamodel.IndexPart{Expr: "'N/A'"}, held: catalog.IndexPart{Expr: "'N/A'"}, want: same},
		{name: "a column for a constant", declared: schemamodel.IndexPart{Name: "a"}, held: catalog.IndexPart{Expr: "1"}, want: different},
		{name: "a condition over constants, ascending", declared: schemamodel.IndexPart{Expr: "DECODE(1, 1, a, c)"}, held: catalog.IndexPart{Name: "A"}, want: undecided},
		{name: "a condition over constants, descending", declared: schemamodel.IndexPart{Expr: "CASE WHEN 1 = 1 THEN a END", Desc: true}, held: catalog.IndexPart{Name: "A", Desc: true}, want: undecided},
		{name: "a conversion to the type of the column", declared: schemamodel.IndexPart{Expr: "TO_CHAR(b)"}, held: catalog.IndexPart{Expr: `"B"`}, want: undecided},
		{name: "a column the catalog holds as an expression", declared: schemamodel.IndexPart{Expr: `"B"`}, held: catalog.IndexPart{Expr: `"B"`}, want: same},
		{name: "a call the server stores whole", declared: schemamodel.IndexPart{Expr: "NVL(b, b)"}, held: catalog.IndexPart{Expr: `"B"`}, want: different},
		{name: "a function of the user", declared: schemamodel.IndexPart{Expr: "f(b)"}, held: catalog.IndexPart{Name: "B"}, want: different},
		{name: "an expression over a descending column", declared: schemamodel.IndexPart{Expr: "a + 1", Desc: true}, held: catalog.IndexPart{Name: "A", Desc: true}, want: different},
		{name: "a column written as an expression", declared: schemamodel.IndexPart{Expr: `"A"`}, held: catalog.IndexPart{Name: "A"}, want: same},
		{name: "a sign that changes nothing", declared: schemamodel.IndexPart{Expr: "+a"}, held: catalog.IndexPart{Name: "A"}, want: same},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declared := storedexpr.DeclaredKeys(schemamodel.Index{Parts: []schemamodel.IndexPart{test.declared}}, "oracle")
			held := storedexpr.HeldKeys(catalog.Index{Parts: []catalog.IndexPart{test.held}})
			c.Assert(storedexpr.CompareKeys(declared, held, "oracle"), qt.Equals, test.want)
		})
	}
}

// TestCompareKeys_OneOfSeveral answers for a whole index: one key that differs
// makes the index another one, and one that nobody can decide leaves it open.
func TestCompareKeys_OneOfSeveral(t *testing.T) {
	declared := storedexpr.DeclaredKeys(schemamodel.Index{Parts: []schemamodel.IndexPart{{Name: "tz"}, {Expr: "TO_CHAR(b)"}, {Name: "0"}}}, "oracle")
	tests := []struct {
		name string
		held []catalog.IndexPart
		want storedexpr.Verdict
	}{
		{name: "the same", held: []catalog.IndexPart{{Name: "TZ"}, {Expr: `TO_CHAR("B")`}, {Expr: "0"}}, want: storedexpr.Same},
		{name: "one open", held: []catalog.IndexPart{{Name: "TZ"}, {Expr: `"B"`}, {Expr: "0"}}, want: storedexpr.Undecided},
		{name: "one open and one another", held: []catalog.IndexPart{{Name: "C"}, {Expr: `"B"`}, {Expr: "0"}}, want: storedexpr.Different},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(storedexpr.CompareKeys(declared, storedexpr.HeldKeys(catalog.Index{Parts: test.held}), "oracle"), qt.Equals, test.want)
		})
	}
}
