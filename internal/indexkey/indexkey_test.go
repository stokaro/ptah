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
