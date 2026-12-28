package chkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/chkey"
)

// clickHouseTable is a table whose ClickHouse key clauses are the overrides
// given.
func clickHouseTable(overrides map[string]string) schemamodel.Table {
	return schemamodel.Table{Name: "t", Overrides: map[string]map[string]string{platform.ClickHouse: overrides}}
}

// The primary key is PRIMARY KEY, or ORDER BY without one, and a column counts
// when the clause uses it, directly or inside an expression, as the server's
// is_in_primary_key does (measured on 24.10 and 26.9).
func TestPrimaryKeyColumns_HappyPath(t *testing.T) {
	columns := []string{"id", "n", "ts", "toDate", `a\b`, "tags.name", "tags.a b", "t"}
	tests := []struct {
		name      string
		overrides map[string]string
		want      map[string]bool
	}{
		{name: "ORDER BY one column", overrides: map[string]string{"order_by": "id"}, want: map[string]bool{"id": true}},
		{name: "ORDER BY a tuple", overrides: map[string]string{"order_by": "(id, n)"}, want: map[string]bool{"id": true, "n": true}},
		{
			name:      "PRIMARY KEY narrower than ORDER BY",
			overrides: map[string]string{"primary_key": "id", "order_by": "(id, n)"},
			want:      map[string]bool{"id": true},
		},
		{
			// toDate names a column here too, and is still read as the function.
			name:      "a column inside an expression",
			overrides: map[string]string{"order_by": "(toDate(ts), id)"},
			want:      map[string]bool{"ts": true, "id": true},
		},
		{name: "quoted names", overrides: map[string]string{"order_by": "(`id`, \"n\")"}, want: map[string]bool{"id": true, "n": true}},
		{
			// The writer doubles a backslash a name holds, so the key names
			// the column a\b rather than one with two backslashes.
			name:      "a quoted name with an escape",
			overrides: map[string]string{"order_by": "(id, `a\\\\b`)"},
			want:      map[string]bool{"id": true, `a\b`: true},
		},
		{name: "a part of a Nested column", overrides: map[string]string{"order_by": "(id, tags.name)"}, want: map[string]bool{"id": true, "tags.name": true}},
		{name: "a part in quotes", overrides: map[string]string{"order_by": "(`tags.name`, lower(`tags`.`a b`))"}, want: map[string]bool{"tags.name": true, "tags.a b": true}},
		{name: "a subscript of a part", overrides: map[string]string{"order_by": "tags.name[n]"}, want: map[string]bool{"tags.name": true, "n": true}},
		{name: "a tuple element by its name", overrides: map[string]string{"order_by": "(t.n, lower(t.ts))"}, want: make(map[string]bool)},
		{name: "a tuple element by its position", overrides: map[string]string{"order_by": "t.1"}, want: map[string]bool{"t": true}},
		{name: "a part in quotes of a column kept whole", overrides: map[string]string{"order_by": "`n.count`"}, want: make(map[string]bool)},
		{name: "a name that is no column", overrides: map[string]string{"order_by": "tuple()"}, want: make(map[string]bool)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, declared := chkey.PrimaryKeyColumns(clickHouseTable(test.overrides), columns)

			c.Assert(declared, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// A table that states neither key clause has no ClickHouse key to read: its
// key, if any, is the one its fields declare.
func TestPrimaryKeyColumns_NoKeyClause(t *testing.T) {
	tests := []struct {
		name  string
		table schemamodel.Table
	}{
		{name: "no overrides", table: schemamodel.Table{Name: "t"}},
		{name: "an engine alone", table: clickHouseTable(map[string]string{"engine": "MergeTree"})},
		{name: "blank clauses", table: clickHouseTable(map[string]string{"order_by": " ", "primary_key": ""})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, declared := chkey.PrimaryKeyColumns(test.table, []string{"id"})

			c.Assert(declared, qt.IsFalse)
			c.Assert(got, qt.IsNil)
		})
	}
}

// A clause concerns a column it reads a part of, and not a column whose name is
// the name of that part.
func TestReferencedColumns_HappyPath(t *testing.T) {
	columns := []string{"id", "x", "t", "tags.value", "tags"}
	tests := []struct {
		name, clause string
		want         map[string]bool
	}{
		{name: "a tuple element", clause: "(t.x, id)", want: map[string]bool{"t": true, "id": true}},
		{name: "a part of a Nested column", clause: "arraySum(tags.value)", want: map[string]bool{"tags.value": true}},
		{name: "a Nested column kept whole", clause: "arraySum(tags.count)", want: map[string]bool{"tags": true}},
		{name: "a part of a Nested column kept whole, in quotes", clause: "arraySum(`tags.count`)", want: map[string]bool{"tags": true}},
		{name: "a name no column begins", clause: "`n.count`", want: make(map[string]bool)},
		{name: "an empty clause", want: make(map[string]bool)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chkey.ReferencedColumns(test.clause, columns), qt.DeepEquals, test.want)
		})
	}
}

// Measured on 24.10 and 26.12, `ORDER BY n.v` over the column `n.v`
// Nullable(UInt32), and over the part n.w Array(Nullable(UInt8)) of a Nested
// column, answers that the sorting key contains nullable columns.
func TestKeyNullabilityReadsDottedNames(t *testing.T) {
	c := qt.New(t)
	columns := []string{"id", "n.v", "n.w"}
	types := map[string]string{"id": "UInt64", "n.v": "Nullable(UInt32)", "n.w": "Array(Nullable(UInt8))"}

	c.Assert(chkey.KeyNotNullColumns("(id, n.v)", "", "", columns), qt.DeepEquals, map[string]bool{"id": true, "n.v": true})
	c.Assert(chkey.NullableReadColumns("(id, n.v + 1)", "", columns), qt.DeepEquals, map[string]bool{"id": true, "n.v": true})
	c.Assert(chkey.ElementNullSources("(id, n.w, n.w[1])", "", types), qt.DeepEquals, []string{"n.w", "n.w[1]"})
	c.Assert(chkey.KeyHoldsNull("n.v", types), qt.IsTrue)
}

func TestKeyExpression(t *testing.T) {
	for _, test := range []struct{ key, want string }{
		{key: "", want: "tuple()"},
		{key: "tuple()", want: "tuple()"},
		{key: "a", want: "(a)"},
		{key: "(a % 10), id", want: "((a % 10), id)"},
		{key: "(a, b), id", want: "((a, b), id)"},
		{key: "tuple(id, a DESC)", want: "tuple(id, a DESC)"},
		{key: "tuple(id, a), b", want: "(tuple(id, a), b)"},
		{key: "(id, position(s, ')'))", want: "(id, position(s, ')'))"},
		{key: "a, b", want: "(a, b)"},
		{key: " (a, b) ", want: "(a, b)"},
		{key: "lower(s)", want: "(lower(s))"},
	} {
		t.Run(test.key, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(chkey.Expression(test.key), qt.Equals, test.want)
		})
	}
}
