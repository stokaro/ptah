package chindexkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/chindexkey"
)

// TestSame_ReadsClickHouseFormattingAsOneKey holds a declared key against the
// one ClickHouse 26.9.14 reports for it in system.data_skipping_indices.
func TestSame_ReadsClickHouseFormattingAsOneKey(t *testing.T) {
	tests := []struct {
		name     string
		declared []string
		reported []string
	}{
		{name: "a column", declared: []string{"s"}, reported: []string{"s"}},
		{name: "two fields against the reported list", declared: []string{"a", "b"}, reported: []string{"a, b"}},
		{name: "a written tuple", declared: []string{"(a,b)"}, reported: []string{"a, b"}},
		{name: "a tuple() call", declared: []string{"tuple(a, b)"}, reported: []string{"a, b"}},
		{name: "a function name in upper case", declared: []string{"LOWER(a)"}, reported: []string{"lower(a)"}},
		{name: "grouping the server adds", declared: []string{"b * 2 + 1"}, reported: []string{"(b * 2) + 1"}},
		{name: "spacing around an operator", declared: []string{"cityHash64(a)%10"}, reported: []string{"cityHash64(a) % 10"}},
		{name: "parentheses the server keeps", declared: []string{"(b)"}, reported: []string{"(b)"}},
		{name: "a string literal", declared: []string{"concat(a, 'X Y')"}, reported: []string{"concat(a, 'X Y')"}},
		// ClickHouse 24.10, 26.3 and 26.11 store these in another spelling.
		{name: "a cast written with AS", declared: []string{"CAST(a AS Int32)"}, reported: []string{"CAST(a, 'Int32')"}},
		{name: "a cast written with ::", declared: []string{"a::Decimal(10,2)"}, reported: []string{"CAST(a, 'Decimal(10, 2)')"}},
		{name: "a CASE expression", declared: []string{"CASE WHEN a > 0 THEN 1 ELSE 0 END"}, reported: []string{"multiIf(a > 0, 1, 0)"}},
		{name: "IS NOT DISTINCT FROM", declared: []string{"a IS NOT DISTINCT FROM b"}, reported: []string{"a <=> b"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chindexkey.Same(test.declared, test.reported), qt.IsTrue)
		})
	}
}

// TestSame_SeesAChangedKey is the other half: a key that indexes something
// else is a different key, whatever the formatting.
func TestSame_SeesAChangedKey(t *testing.T) {
	tests := []struct {
		name     string
		declared []string
		reported []string
	}{
		{name: "another column", declared: []string{"b"}, reported: []string{"s"}},
		{name: "a column against an expression of it", declared: []string{"lower(s)"}, reported: []string{"s"}},
		{name: "another function", declared: []string{"upper(a)"}, reported: []string{"lower(a)"}},
		{name: "the keys in another order", declared: []string{"b", "a"}, reported: []string{"a, b"}},
		{name: "a key fewer", declared: []string{"a"}, reported: []string{"a, b"}},
		{name: "grouping changes the indexed value", declared: []string{"(a + b) * 2"}, reported: []string{"a + b * 2"}},
		{name: "column names differ in case", declared: []string{"Ab"}, reported: []string{"ab"}},
		{name: "a column within a call differs in case", declared: []string{"LOWER(Ab)"}, reported: []string{"lower(ab)"}},
		{name: "another constant", declared: []string{"b * 3 + 1"}, reported: []string{"(b * 2) + 1"}},
		{name: "another string literal", declared: []string{"concat(a, 'x y')"}, reported: []string{"concat(a, 'X Y')"}},
		{name: "a call against a bare name", declared: []string{"f(a)"}, reported: []string{"f a"}},
		{name: "a cast to another type", declared: []string{"a::Int32"}, reported: []string{"CAST(a, 'Int64')"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chindexkey.Same(test.declared, test.reported), qt.IsFalse)
		})
	}
}

// TestExpression joins key parts into the expression ADD INDEX takes.
func TestExpression(t *testing.T) {
	tests := []struct {
		name  string
		parts []string
		want  string
	}{
		{name: "no parts", parts: nil, want: ""},
		{name: "one column", parts: []string{"s"}, want: "s"},
		{name: "one call", parts: []string{"lower(s)"}, want: "lower(s)"},
		{name: "several parts", parts: []string{"a", "b"}, want: "(a, b)"},
		{name: "a reported list", parts: []string{"a, b"}, want: "(a, b)"},
		{name: "a comma inside a call", parts: []string{"f(a, b)"}, want: "f(a, b)"},
		{name: "a comma inside a literal", parts: []string{"concat(a, ',')"}, want: "concat(a, ',')"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chindexkey.Expression(test.parts), qt.Equals, test.want)
		})
	}
}

func TestReadPartsDistinguishesColumnKeysFromExpressions(t *testing.T) {
	tests := []struct {
		name string
		key  string
		want []catalog.IndexPart
	}{
		{name: "bare column", key: "s", want: []catalog.IndexPart{{Name: "s"}}},
		{name: "quoted column with punctuation", key: "`metric-name`", want: []catalog.IndexPart{{Name: "metric-name"}}},
		{name: "list of columns", key: "a, `metric-name`", want: []catalog.IndexPart{{Name: "a"}, {Name: "metric-name"}}},
		{name: "bare literal", key: "NULL", want: []catalog.IndexPart{{Expr: "NULL"}}},
		{name: "quoted literal name", key: "`NULL`", want: []catalog.IndexPart{{Name: "NULL"}}},
		{name: "literal string", key: "'s'", want: []catalog.IndexPart{{Expr: "'s'"}}},
		{name: "expression amid column names", key: "s, lower(a)", want: []catalog.IndexPart{{Expr: "s, lower(a)"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chindexkey.ReadParts(test.key), qt.DeepEquals, test.want)
		})
	}
}

// TestReported writes the key of a catalog index as [chindexkey.Written]
// writes a declared one. A catalog projected from a declaration that names
// only key columns carries Columns and no Parts, and those columns are names:
// read as expressions, `x-y` would compare as x - y, and read as nothing, the
// key would differ from every declaration.
func TestReported(t *testing.T) {
	tests := []struct {
		name  string
		index catalog.Index
		want  []string
	}{
		{
			name:  "a reported expression",
			index: catalog.Index{Columns: []string{"x"}, Parts: []catalog.IndexPart{{Expr: "x - y"}}},
			want:  []string{"x - y"},
		},
		{
			name:  "declared parts",
			index: catalog.Index{Columns: []string{"x-y"}, Parts: []catalog.IndexPart{{Name: "x-y"}, {Expr: "lower(s)"}}},
			want:  []string{"`x-y`", "lower(s)"},
		},
		{
			name:  "key columns only",
			index: catalog.Index{Columns: []string{"x-y", "s"}},
			want:  []string{"`x-y`", "`s`"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chindexkey.Reported(test.index), qt.DeepEquals, test.want)
		})
	}
}
