package indexkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/indexkey"
)

// TestRead_PostgreSQL_HappyPath reads each clause of a key, as an author
// writes it and as pg_get_indexdef prints it.
func TestRead_PostgreSQL_HappyPath(t *testing.T) {
	tests := []struct {
		name, element string
		want          indexkey.Key
		suffixed      bool
	}{
		{name: "a column", element: `"name"`, want: indexkey.Key{Column: `"name"`}},
		{name: "a call", element: "lower(name)", want: indexkey.Key{Expr: "lower(name)"}},
		{name: "a call of a schema", element: "app.fold(name, 'x')", want: indexkey.Key{Expr: "app.fold(name, 'x')"}},
		{name: "an expression", element: "((a || b))", want: indexkey.Key{Expr: "(a || b)"}},
		{name: "a collation", element: `a COLLATE "C"`, want: indexkey.Key{Column: "a", Collation: "C"}, suffixed: true},
		{name: "a bare collation folds", element: "a collate Ucs_Basic", want: indexkey.Key{Column: "a", Collation: "ucs_basic"}, suffixed: true},
		{name: "a collation of a schema", element: `a COLLATE app."Mixed"`, want: indexkey.Key{Column: "a", Collation: `"app"."Mixed"`}, suffixed: true},
		{name: "a collation and a direction", element: `a COLLATE "C" DESC NULLS LAST`,
			want: indexkey.Key{Column: "a", Collation: "C", Desc: true, NullsOrder: "LAST"}, suffixed: true},
		{name: "a collation and an operator class", element: `a COLLATE "C" text_pattern_ops`,
			want: indexkey.Key{Column: "a", Collation: "C", Operator: "text_pattern_ops"}, suffixed: true},
		{name: "a collation and a class, each of a schema", element: `a COLLATE pg_catalog."C" extensions.gin_trgm_ops`,
			want: indexkey.Key{Column: "a", Collation: `"pg_catalog"."C"`, Operator: "extensions.gin_trgm_ops"}, suffixed: true},
		{name: "a call with a collation", element: `lower(b) COLLATE "C"`, want: indexkey.Key{Expr: "lower(b)", Collation: "C"}, suffixed: true},
		{name: "a call with a direction", element: "lower(b) DESC", want: indexkey.Key{Expr: "lower(b)", Desc: true}, suffixed: true},
		{name: "a collation inside an expression", element: `((a COLLATE "C") || b) DESC`,
			want: indexkey.Key{Expr: `(a COLLATE "C") || b`, Desc: true}, suffixed: true},
		{name: "a class of a schema", element: `"name" extensions.gin_trgm_ops`,
			want: indexkey.Key{Column: `"name"`, Operator: "extensions.gin_trgm_ops"}, suffixed: true},
		{name: "a quoted class of a quoted schema", element: `name "My Ext"."Ops" DESC`,
			want: indexkey.Key{Column: "name", Operator: `"My Ext"."Ops"`, Desc: true}, suffixed: true},
		{name: "quotes a class does not need", element: `name "extensions"."gin_trgm_ops"`,
			want: indexkey.Key{Column: "name", Operator: "extensions.gin_trgm_ops"}, suffixed: true},
		{name: "a class with parameters", element: `v ext.gist_ops (siglen = '64', b=2)`,
			want: indexkey.Key{Column: "v", Operator: "ext.gist_ops(siglen=64, b=2)"}, suffixed: true},
		{name: "ASC says nothing", element: "a ASC", want: indexkey.Key{Column: "a"}, suffixed: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			keys, suffixed, ok := indexkey.Read(test.element, "postgres")

			c.Assert(ok, qt.IsTrue)
			c.Assert(keys, qt.DeepEquals, []indexkey.Key{test.want})
			c.Assert(suffixed, qt.Equals, test.suffixed)
		})
	}
}

// TestRead_InsideParentheses reads a key in parentheses as PostgreSQL stores it:
// a COLLATE over the whole of the expression is the collation of the key, and a
// column is a column. Measured on PostgreSQL 18, pg_get_indexdef prints each of
// the elements that way.
func TestRead_InsideParentheses(t *testing.T) {
	for _, test := range []struct {
		name, element string
		want          indexkey.Key
	}{
		{name: "a column", element: "(a)", want: indexkey.Key{Column: "a"}},
		{name: "a column in two pairs", element: "((a)) DESC", want: indexkey.Key{Column: "a", Desc: true}},
		{name: "a column of its table", element: "(t.a)", want: indexkey.Key{Column: "a"}},
		{name: "a column of a table of a schema", element: `(public.t."A") DESC NULLS LAST`, want: indexkey.Key{Column: `"A"`, Desc: true, NullsOrder: "LAST"}},
		{name: "a collated column", element: `(a COLLATE "C")`, want: indexkey.Key{Column: "a", Collation: "C"}},
		{name: "a collated column with a class", element: `((a COLLATE "C")) text_pattern_ops DESC`,
			want: indexkey.Key{Column: "a", Collation: "C", Operator: "text_pattern_ops", Desc: true}},
		{name: "a call", element: `(lower(a) COLLATE pg_catalog."C")`, want: indexkey.Key{Expr: "lower(a)", Collation: `"pg_catalog"."C"`}},
		{name: "a cast", element: `(n::text COLLATE "C")`, want: indexkey.Key{Expr: "n::text", Collation: "C"}},
		{name: "a cast of a group", element: `((b)::text COLLATE "C")`, want: indexkey.Key{Expr: "(b)::text", Collation: "C"}},
		{name: "a group with an operator", element: `((a || 'x') COLLATE "C") DESC`, want: indexkey.Key{Expr: "a || 'x'", Collation: "C", Desc: true}},
		{name: "a CASE", element: `(CASE WHEN n > 0 THEN a ELSE b END COLLATE "C")`,
			want: indexkey.Key{Expr: "CASE WHEN n > 0 THEN a ELSE b END", Collation: "C"}},
		{name: "the outer of two collations", element: `(a COLLATE "C") COLLATE "POSIX"`, want: indexkey.Key{Column: "a", Collation: "POSIX"}},
		{name: "the outer of two inner collations", element: `((lower(a) COLLATE "C") COLLATE "POSIX")`,
			want: indexkey.Key{Expr: "lower(a)", Collation: "POSIX"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			keys, suffixed, ok := indexkey.Read(test.element, "postgres")

			c.Assert(ok, qt.IsTrue)
			c.Assert(keys, qt.DeepEquals, []indexkey.Key{test.want})
			c.Assert(suffixed, qt.IsTrue)
		})
	}
}

// TestRead_InsideParentheses_StaysAnExpression keeps the text of an expression
// whose COLLATE applies to a part of it, and of a constant: an index over true
// holds a table to one row.
func TestRead_InsideParentheses_StaysAnExpression(t *testing.T) {
	for _, test := range []struct{ name, dialect, element, want string }{
		{name: "the last operand", dialect: "postgres", element: `(a || b COLLATE "C")`, want: `a || b COLLATE "C"`},
		{name: "the first operand", dialect: "postgres", element: `((a COLLATE "C") || b)`, want: `(a COLLATE "C") || b`},
		{name: "the zone of a time", dialect: "postgres", element: `(ts AT TIME ZONE z COLLATE "C")`, want: `ts AT TIME ZONE z COLLATE "C"`},
		{name: "a constant", dialect: "postgres", element: "(true)", want: "true"},
		{name: "a number", dialect: "postgres", element: "(1)", want: "1"},
		{name: "a number with a fraction", dialect: "postgres", element: "(1.5)", want: "1.5"},
		{name: "a call", dialect: "postgres", element: "((lower(a)))", want: "(lower(a))"},
		{name: "a column on an engine with no such rule", dialect: "sqlite", element: "(a)", want: "a"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			keys, suffixed, ok := indexkey.Read(test.element, test.dialect)

			c.Assert(ok, qt.IsTrue)
			c.Assert(keys, qt.DeepEquals, []indexkey.Key{{Expr: test.want}})
			c.Assert(suffixed, qt.IsFalse)
		})
	}
}

// TestRead_YugabyteDB reads HASH and a direction, which decide how YugabyteDB
// splits the index.
func TestRead_YugabyteDB(t *testing.T) {
	tests := []struct {
		name, element string
		want          []indexkey.Key
	}{
		{name: "a hash key", element: "a HASH", want: []indexkey.Key{{Column: "a", Sharding: "HASH"}}},
		{name: "a range key", element: "a ASC", want: []indexkey.Key{{Column: "a", Sharding: "RANGE"}}},
		{name: "a descending key", element: "a DESC", want: []indexkey.Key{{Column: "a", Sharding: "RANGE", Desc: true}}},
		{name: "neither", element: "a", want: []indexkey.Key{{Column: "a"}}},
		{name: "a hash of two columns", element: `(a, "B") HASH`, want: []indexkey.Key{{Column: "a", Sharding: "HASH"}, {Column: `"B"`, Sharding: "HASH"}}},
		{name: "a hash of an expression", element: "((a + 1)) HASH", want: []indexkey.Key{{Expr: "(a + 1)", Sharding: "HASH"}}},
		{name: "a class before it", element: "a text_pattern_ops HASH", want: []indexkey.Key{{Column: "a", Operator: "text_pattern_ops", Sharding: "HASH"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			keys, _, ok := indexkey.Read(test.element, "yugabytedb")

			c.Assert(ok, qt.IsTrue)
			c.Assert(keys, qt.DeepEquals, test.want)
		})
	}
}

// TestRead_Oracle reads a key that is an expression without parentheses, and a
// column in parentheses as the column. Measured on Oracle 23.26.4, the server
// stores each of the elements as the key it is read as.
func TestRead_Oracle(t *testing.T) {
	for _, test := range []struct {
		name, element string
		want          indexkey.Key
		suffixed      bool
	}{
		{name: "a column", element: `"mC" DESC`, want: indexkey.Key{Column: `"mC"`, Desc: true}, suffixed: true},
		{name: "a column named like the direction", element: `"DESC"`, want: indexkey.Key{Column: `"DESC"`}},
		{name: "a number", element: "1.5", want: indexkey.Key{Expr: "1.5"}},
		{name: "a number with an exponent", element: "1e3", want: indexkey.Key{Expr: "1e3"}},
		{name: "a number with a suffix", element: "2d DESC", want: indexkey.Key{Expr: "2d", Desc: true}, suffixed: true},
		{name: "a number and a direction", element: "0 DESC", want: indexkey.Key{Expr: "0", Desc: true}, suffixed: true},
		{name: "NULL", element: "null", want: indexkey.Key{Expr: "null"}},
		{name: "a column named by a number", element: `"1" DESC`, want: indexkey.Key{Column: `"1"`, Desc: true}, suffixed: true},
		{name: "a column in parentheses", element: "((a)) DESC", want: indexkey.Key{Column: "a", Desc: true}, suffixed: true},
		{name: "a call", element: "UPPER(b) DESC", want: indexkey.Key{Expr: "UPPER(b)", Desc: true}, suffixed: true},
		{name: "a call and nothing after it", element: "UPPER(b)", want: indexkey.Key{Expr: "UPPER(b)"}},
		{name: "an operand last", element: "a || b", want: indexkey.Key{Expr: "a || b"}},
		{name: "an operand before the direction", element: "a + c DESC", want: indexkey.Key{Expr: "a + c", Desc: true}, suffixed: true},
		{name: "a group before an operator", element: "(a + c) * 2 ASC", want: indexkey.Key{Expr: "(a + c) * 2"}, suffixed: true},
		{name: "a CASE", element: "CASE WHEN a = 1 THEN b END DESC", want: indexkey.Key{Expr: "CASE WHEN a = 1 THEN b END", Desc: true}, suffixed: true},
		{name: "a collation of a column", element: "b COLLATE BINARY_CI DESC", want: indexkey.Key{Expr: "b COLLATE BINARY_CI", Desc: true}, suffixed: true},
		{name: "a collation inside a call", element: "UPPER(b COLLATE BINARY_CI) DESC", want: indexkey.Key{Expr: "UPPER(b COLLATE BINARY_CI)", Desc: true}, suffixed: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			keys, suffixed, ok := indexkey.Read(test.element, "oracle")

			c.Assert(ok, qt.IsTrue)
			c.Assert(keys, qt.DeepEquals, []indexkey.Key{test.want})
			c.Assert(suffixed, qt.Equals, test.suffixed)
		})
	}
}

// TestRead_LeavesAnElementItDoesNotRead_FailurePath keeps the text of an
// element whose clause another dialect owns, or no dialect has.
func TestRead_LeavesAnElementItDoesNotRead_FailurePath(t *testing.T) {
	tests := []struct{ name, dialect, element string }{
		{name: "nothing", dialect: "postgres", element: "  "},
		{name: "a COLLATE with no name", dialect: "postgres", element: "a COLLATE"},
		{name: "two COLLATEs", dialect: "postgres", element: `a COLLATE "C" COLLATE "D"`},
		{name: "a collation of three parts", dialect: "postgres", element: `a COLLATE x.y."C"`},
		{name: "two expressions", dialect: "postgres", element: "(a) || (b)"},
		{name: "a collation SQLite spells its own way", dialect: "sqlite", element: "a COLLATE NOCASE"},
		{name: "a MySQL prefix length", dialect: "mysql", element: "name(10)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			keys, suffixed, ok := indexkey.Read(test.element, test.dialect)

			c.Assert(ok, qt.IsFalse)
			c.Assert(suffixed, qt.IsFalse)
			c.Assert(keys, qt.HasLen, 0)
		})
	}
}
