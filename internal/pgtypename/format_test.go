package pgtypename_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/pgtypename"
)

// TestFormat_IsTheServersSpelling holds each spelling to what format_type
// reports for a domain over it, measured on PostgreSQL 16.16.
func TestFormat_IsTheServersSpelling(t *testing.T) {
	tests := []struct {
		spelling, want string
	}{
		{spelling: "time", want: "time without time zone"},
		{spelling: "time(0)", want: "time(0) without time zone"},
		{spelling: "TIMETZ", want: "time with time zone"},
		{spelling: "time (2) with time zone", want: "time(2) with time zone"},
		{spelling: "timestamp", want: "timestamp without time zone"},
		{spelling: "timestamp(3)", want: "timestamp(3) without time zone"},
		{spelling: "timestamptz(3)", want: "timestamp(3) with time zone"},
		{spelling: "timestamp(3) without time zone", want: "timestamp(3) without time zone"},
		{spelling: "numeric", want: "numeric"},
		{spelling: "numeric(10)", want: "numeric(10,0)"},
		{spelling: "numeric(5, -2)", want: "numeric(5,-2)"},
		{spelling: "dec(10,2)", want: "numeric(10,2)"},
		{spelling: "DECIMAL", want: "numeric"},
		{spelling: "float", want: "double precision"},
		{spelling: "float(20)", want: "real"},
		{spelling: "float(25)", want: "double precision"},
		{spelling: "float8", want: "double precision"},
		{spelling: "double  precision", want: "double precision"},
		{spelling: "char", want: "character(1)"},
		{spelling: "character(5)", want: "character(5)"},
		{spelling: "nchar(3)", want: "character(3)"},
		{spelling: "national character varying(5)", want: "character varying(5)"},
		{spelling: "varchar", want: "character varying"},
		{spelling: "VARCHAR (20)", want: "character varying(20)"},
		{spelling: "bpchar", want: "bpchar"},
		{spelling: "bpchar(4)", want: "character(4)"},
		{spelling: `"char"`, want: `"char"`},
		{spelling: "bit", want: "bit(1)"},
		{spelling: "varbit(5)", want: "bit varying(5)"},
		{spelling: "bit varying", want: "bit varying"},
		{spelling: "int[3]", want: "integer[]"},
		{spelling: "int[][]", want: "integer[]"},
		{spelling: "int array[4]", want: "integer[]"},
		{spelling: "varchar(5)[]", want: "character varying(5)[]"},
		{spelling: "interval", want: "interval"},
		{spelling: "interval(3)", want: "interval(3)"},
		{spelling: "INTERVAL year TO month", want: "interval year to month"},
		{spelling: "interval day to second (3)", want: "interval day to second(3)"},
		{spelling: "pg_catalog.int4", want: "integer"},
		{spelling: `"pg_catalog"."varchar"(9)`, want: "character varying(9)"},
		{spelling: "serial", want: "integer"},
		{spelling: "text", want: "text"},
		{spelling: `"text"`, want: "text"},
		{spelling: "Mood", want: "mood"},
		{spelling: `App."Mood"[2]`, want: `app."Mood"[]`},
		{spelling: "public.vector(3)", want: "public.vector(3)"},
	}
	for _, test := range tests {
		t.Run(test.spelling, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(pgtypename.Format(test.spelling), qt.Equals, test.want)
			c.Assert(pgtypename.Format(test.want), qt.Equals, test.want)
		})
	}
}

// TestSame pins what a declared type and a held one agree on.
func TestSame(t *testing.T) {
	tests := []struct {
		name, declared, held string
		want                 bool
	}{
		{name: "an alias", declared: "time", held: "time without time zone", want: true},
		{name: "another precision", declared: "time(1)", held: "time(2) without time zone"},
		{name: "the default schema written out", declared: "public.mood", held: "mood", want: true},
		{name: "a name left to the search path", declared: "citext", held: "extensions.citext", want: true},
		{name: "another schema", declared: "app.mood", held: "mood"},
		{name: "another letter case", declared: `"Mood"`, held: "mood"},
		{name: "a schema of another letter case", declared: `"App".mood`, held: "app.mood"},
		{name: "a user type named as a built-in one", declared: "text", held: "app.text"},
		{name: "a quoted grammar word", declared: `"float"`, held: "double precision"},
		{name: "an array", declared: "mood[]", held: "mood"},
		{name: "another width", declared: "vector(3)", held: "vector(4)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(pgtypename.Same(test.declared, test.held, "public"), qt.Equals, test.want)
		})
	}
}

// TestBuiltIn separates PostgreSQL's own names from a declared type's.
func TestBuiltIn(t *testing.T) {
	tests := []struct {
		spelling string
		want     bool
	}{
		{spelling: "float", want: true}, {spelling: "dec", want: true}, {spelling: "nchar", want: true},
		{spelling: "nchar varying", want: true}, {spelling: "national char", want: true},
		{spelling: "national char varying", want: true}, {spelling: "char varying", want: true},
		{spelling: "timestamp(3) with time zone", want: true}, {spelling: "MONEY", want: true},
		{spelling: "bigserial", want: true}, {spelling: "int4[]", want: true}, {spelling: `"money"`, want: true},
		{spelling: `"float"`}, {spelling: `"Money"`}, {spelling: "app.money"}, {spelling: "mood"}, {spelling: ""},
	}
	for _, test := range tests {
		t.Run(test.spelling, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(pgtypename.BuiltIn(test.spelling), qt.Equals, test.want)
		})
	}
}

// TestWithoutModifier drops what a range's subtype and a routine's argument do
// not keep.
func TestWithoutModifier(t *testing.T) {
	tests := []struct {
		spelling, want string
	}{
		{spelling: "numeric(10)", want: "numeric"},
		{spelling: "time(0)", want: "time without time zone"},
		{spelling: "timestamptz(3)[]", want: "timestamp with time zone[]"},
		{spelling: "char", want: "character"},
		{spelling: "bpchar", want: "character"},
		{spelling: "bit(3)", want: "bit"},
		{spelling: "float(20)", want: "real"},
		{spelling: "interval day to second(3)", want: "interval"},
		{spelling: "extensions.vector(3)", want: "extensions.vector"},
	}
	for _, test := range tests {
		t.Run(test.spelling, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(pgtypename.WithoutModifier(test.spelling), qt.Equals, test.want)
		})
	}
}

// TestFormatName reads a name alone.
func TestFormatName(t *testing.T) {
	tests := []struct {
		name, input, want string
		found             bool
	}{
		{name: "an alias in any letter case", input: "TimestampTZ", want: "timestamp with time zone", found: true},
		{name: "a serial word", input: "bigserial", want: "bigint", found: true},
		{name: "the server's own words", input: "integer", want: "integer", found: true},
		{name: "a character type", input: "char", want: "character", found: true},
		{name: "a modifier", input: "varchar(20)"},
		{name: "an array", input: "int[]"},
		{name: "a created type", input: "mood"},
		{name: "a quoted name", input: `"TEXT"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, found := pgtypename.FormatName(test.input)

			c.Assert(found, qt.Equals, test.found)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestIntegerWidens orders the three integer types by what they hold.
func TestIntegerWidens(t *testing.T) {
	tests := []struct {
		name, before, after string
		want                bool
	}{
		{name: "smallint to integer", before: "smallint", after: "integer", want: true},
		{name: "integer to bigint", before: "integer", after: "bigint", want: true},
		{name: "the same type", before: "integer", after: "integer"},
		{name: "bigint to integer", before: "bigint", after: "integer"},
		{name: "a type that is no integer", before: "text", after: "bigint"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(pgtypename.IntegerWidens(test.before, test.after), qt.Equals, test.want)
		})
	}
}

// TestReference compares references to one object by their parts.
func TestReference(t *testing.T) {
	tests := []struct {
		name, declared, held string
		want                 bool
	}{
		{name: "the implicit catalog schema", declared: "pg_catalog.numeric_ops", held: "numeric_ops", want: true},
		{name: "quotes the server does not need", declared: `"pg_catalog"."numrange_subdiff"`, held: "numrange_subdiff", want: true},
		{name: "an unquoted letter case", declared: "NUMERIC_OPS", held: "numeric_ops", want: true},
		{name: "a quoted letter case", declared: `"NUMERIC_OPS"`, held: "numeric_ops"},
		{name: "another schema", declared: "app.numeric_ops", held: "numeric_ops"},
		{name: "white space in a quoted schema", declared: `" app ".numeric_ops`, held: "app.numeric_ops"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(pgtypename.Reference(test.declared) == pgtypename.Reference(test.held), qt.Equals, test.want)
		})
	}
}
