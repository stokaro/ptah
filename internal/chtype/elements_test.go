package chtype_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/chtype"
)

// A type holds NULL where a Nullable sits anywhere inside it. Measured on
// 26.3, the server refuses a key element of each type that holds NULL.
func TestHoldsNull(t *testing.T) {
	tests := []struct {
		typ  string
		want bool
	}{
		{typ: "Nullable(Int32)", want: true},
		{typ: "LowCardinality(Nullable(String))", want: true},
		{typ: "Array(Nullable(Int32))", want: true},
		{typ: "Array(Array(Nullable(Int8)))", want: true},
		{typ: "Tuple(a Nullable(Int32), b Int32)", want: true},
		{typ: "Map(String, nullable(Int32))", want: true},
		{typ: "Int32"},
		{typ: "Array(Int32)"},
		{typ: "Tuple(a Int32, b String)"},
		{typ: "Enum8('Nullable(x)' = 1)"},
	}
	for _, test := range tests {
		t.Run(test.typ, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(chtype.HoldsNull(test.typ), qt.Equals, test.want)
		})
	}
}

// An access takes the element type out of an array, the value type out of a
// map, and the type of the named element out of a tuple.
func TestElementType_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		typ    string
		access chtype.Access
		want   string
	}{
		{name: "a subscript of an array", typ: "Array(Nullable(Int32))", access: chtype.Access{Subscript: true}, want: "Nullable(Int32)"},
		{name: "a subscript of an array of arrays", typ: "Array(Array(Int8))", access: chtype.Access{Subscript: true}, want: "Array(Int8)"},
		{name: "a subscript of a map", typ: "Map(String, Nullable(Int32))", access: chtype.Access{Subscript: true}, want: "Nullable(Int32)"},
		{name: "a tuple element by position", typ: "Tuple(a Nullable(Int32), b Int32)", access: chtype.Access{Position: 2}, want: "Int32"},
		{name: "a tuple element by name", typ: "Tuple(a Nullable(Int32), b Int32)", access: chtype.Access{Name: "a"}, want: "Nullable(Int32)"},
		{name: "a quoted tuple element name", typ: "Tuple(`a b` Map(String, Int32))", access: chtype.Access{Name: "a b"}, want: "Map(String, Int32)"},
		{name: "an unnamed tuple element", typ: "Tuple(Int32, Nullable(String))", access: chtype.Access{Position: 2}, want: "Nullable(String)"},
		{name: "a comma inside a string", typ: "Tuple(e Enum8('a,b' = 1), f Int32)", access: chtype.Access{Position: 2}, want: "Int32"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := chtype.ElementType(test.typ, test.access)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// An access a type has no element for reports false.
func TestElementType_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		typ    string
		access chtype.Access
	}{
		{name: "a subscript of a scalar", typ: "Int32", access: chtype.Access{Subscript: true}},
		{name: "a subscript of a tuple", typ: "Tuple(a Int32)", access: chtype.Access{Subscript: true}},
		{name: "a position past the end", typ: "Tuple(a Int32)", access: chtype.Access{Position: 2}},
		{name: "a name the tuple lacks", typ: "Tuple(a Int32)", access: chtype.Access{Name: "b"}},
		{name: "a tuple element of an array", typ: "Array(Int32)", access: chtype.Access{Position: 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := chtype.ElementType(test.typ, test.access)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}

// A Nested type holds a name and a type for each element, a quoted name
// without its quotes.
func TestNestedElements_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		typ  string
		want []chtype.Element
	}{
		{name: "two elements", typ: "Nested(name String, value UInt32)", want: []chtype.Element{{Name: "name", Type: "String"}, {Name: "value", Type: "UInt32"}}},
		{name: "one element", typ: " Nested ( z UInt8 ) ", want: []chtype.Element{{Name: "z", Type: "UInt8"}}},
		{
			name: "a type with commas and a parenthesis in a string",
			typ:  "Nested(e Enum8('a, b' = 1, ')' = 2), d Decimal(9, 2))",
			want: []chtype.Element{{Name: "e", Type: "Enum8('a, b' = 1, ')' = 2)"}, {Name: "d", Type: "Decimal(9, 2)"}},
		},
		{name: "a quoted name", typ: "Nested(`a b` LowCardinality(String))", want: []chtype.Element{{Name: "a b", Type: "LowCardinality(String)"}}},
		{name: "a Nested inside", typ: "Nested(i Nested(x UInt8, y UInt8))", want: []chtype.Element{{Name: "i", Type: "Nested(x UInt8, y UInt8)"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := chtype.NestedElements(test.typ)

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// The server splits a column whose type is Nested itself. Measured on 24.10 and
// 26.12, a Nested inside an array or a tuple stays whole, and nested in lower
// case is a syntax error.
func TestNestedElements_FailurePath(t *testing.T) {
	for _, typ := range []string{
		"", "String", "Array(Nested(a UInt8))", "Array(Tuple(a UInt8, b UInt8))", "Tuple(k Nested(a UInt8))",
		"nested(a UInt8)", "Nested", "Nested()", "Nested(UInt8)", "Nested(a UInt8, String)", "Nested(a UInt8",
	} {
		t.Run(typ, func(t *testing.T) {
			c := qt.New(t)

			got, ok := chtype.NestedElements(typ)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.IsNil)
		})
	}
}
