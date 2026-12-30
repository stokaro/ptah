package routineargs_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/routineargs"
)

// TestSignature_AgreesWithTheCatalog is the measured regression
// set: every row is a declaration and the identity arguments PostgreSQL 18
// actually reported for the function created from it.
//
// The normalizer's job is to make the two sides comparable, not to reproduce
// the catalog, so the assertion is that both sides normalize to ONE value
// rather than to any particular spelling.
func TestSignature_AgreesWithTheCatalog(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		identity string
	}{
		{name: "a canonical type is unchanged", declared: "a integer", identity: "a integer"},
		{name: "the int alias", declared: "a int", identity: "a integer"},
		{name: "the int4 alias", declared: "a int4", identity: "a integer"},
		{name: "a type modifier is dropped", declared: "a varchar(50)", identity: "a character varying"},
		{name: "a default is dropped", declared: "a text DEFAULT (quote_literal('x'))", identity: "a text"},
		{name: "the redundant IN mode is dropped and OUT is kept", declared: "IN a int, OUT b int", identity: "a integer, OUT b integer"},
		{name: "no arguments", declared: "", identity: ""},
		{name: "variadic keeps its mode and array", declared: "VARIADIC a int[]", identity: "VARIADIC a integer[]"},
		{name: "two arguments with modifiers", declared: "a bool, b numeric(10,2)", identity: "a boolean, b numeric"},
		{name: "inout is kept", declared: "INOUT a int", identity: "INOUT a integer"},
		{name: "a quoted type survives", declared: `a timestamptz, b "char"`, identity: `a timestamp with time zone, b "char"`},
		{
			// A comma inside a default's literal or array is not one between
			// arguments.
			name:     "defaults holding commas",
			declared: `a varchar(50), b numeric(10,2) = 1.5, "Label" text DEFAULT 'A,b', d int[] DEFAULT ARRAY[1, 2], e text DEFAULT NULL`,
			identity: `a character varying, b numeric, "Label" text, d integer[], e text`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(routineargs.Signature(test.declared), qt.Equals,
				routineargs.Signature(test.identity))
		})
	}
}

// TestSignature_KeepsDistinctSignaturesApart is the control for
// the table above.
//
// A normalizer that reduced everything to one value would satisfy every row
// there and make every overload compare equal, which is the defect this exists
// to fix rather than a stricter version of it.
func TestSignature_KeepsDistinctSignaturesApart(t *testing.T) {
	tests := []struct {
		name  string
		left  string
		right string
	}{
		{name: "different types", left: "a integer", right: "a text"},
		{name: "different arity", left: "a integer", right: "a integer, b integer"},
		{name: "an array is not its element", left: "a integer", right: "a integer[]"},
		{name: "a mode is part of the identity", left: "a integer", right: "INOUT a integer"},
		{name: "no arguments is not one argument", left: "", right: "a integer"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(routineargs.Signature(test.left), qt.Not(qt.Equals),
				routineargs.Signature(test.right))
		})
	}
}

// TestInputTypes_AgreesWithTheCatalog is the measured regression set for grant
// targets: every row is an argument list a GRANT or REVOKE may name a routine
// by and the identity arguments PostgreSQL 18 reported for that routine.
// PostgreSQL resolved each spelling on the left to the routine on the right.
func TestInputTypes_AgreesWithTheCatalog(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		identity string
	}{
		{name: "aliases", declared: "float, dec, varbit, nchar, bpchar, char varying, national character varying", identity: "double precision, numeric, bit varying, character, character, character varying, character varying"},
		{name: "array syntax", declared: "integer ARRAY, integer[3], names varchar(20) ARRAY", identity: "int[], int[], varchar[]"},
		{name: "catalog type", declared: "pg_catalog.int4", identity: "integer"},
		{name: "mode after name", declared: "a IN integer, b OUT text", identity: "integer"},
		{name: "comments", declared: "a integer, -- first, the id\n b /* text, other */ integer", identity: "integer, integer"},
		{name: "dollar defaults", declared: "a text DEFAULT $$x,y$$, b text DEFAULT $tag$x,y$tag$", identity: "text, text"},
		{name: "a bare type against a named parameter", declared: "uuid", identity: "p_id uuid"},
		{name: "a named parameter against itself", declared: "p_id uuid", identity: "p_id uuid"},
		{name: "a different parameter name", declared: "other uuid", identity: "p_id uuid"},
		{name: "the IN mode", declared: "IN p_id uuid", identity: "p_id uuid"},
		{name: "an OUT argument is not part of the target", declared: "uuid", identity: "p_id uuid, OUT n integer"},
		{name: "an alias", declared: "int, text", identity: "a integer, b text"},
		{name: "a multi-word type with no name", declared: "double precision", identity: "x double precision"},
		{name: "a multi-word type with a name", declared: "at timestamp with time zone", identity: "at timestamp with time zone"},
		{name: "a modifier is dropped", declared: "varchar(10)", identity: "code character varying"},
		{name: "an array", declared: "uuid[]", identity: "ids uuid[]"},
		{name: "no arguments", declared: "", identity: ""},
		{name: "case and spacing", declared: "UUID ,  TEXT", identity: "a uuid, b text"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(routineargs.InputTypes(test.declared), qt.Equals, routineargs.InputTypes(test.identity))
		})
	}
}

// TestInputTypes_KeepsDistinctTargetsApart is the control for the table above.
func TestInputTypes_KeepsDistinctTargetsApart(t *testing.T) {
	tests := []struct {
		name  string
		left  string
		right string
	}{
		{name: "different types", left: "uuid", right: "text"},
		{name: "different arity", left: "uuid", right: "uuid, uuid"},
		{name: "an array is not its element", left: "uuid", right: "uuid[]"},
		{name: "no arguments is not one argument", left: "", right: "uuid"},
		{name: "an INOUT argument is an input", left: "", right: "INOUT n integer"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(routineargs.InputTypes(test.left), qt.Not(qt.Equals), routineargs.InputTypes(test.right))
		})
	}
}

// TestArgumentTypes_NamesEveryArgumentsType pins the types an argument list
// names, each without its mode, its name or its default: the types a routine
// depends on, OUT and INOUT arguments included.
func TestArgumentTypes_NamesEveryArgumentsType(t *testing.T) {
	tests := []struct {
		name      string
		arguments string
		want      []string
	}{
		{name: "no arguments", arguments: "", want: nil},
		{name: "a named argument", arguments: "r item_skus", want: []string{"item_skus"}},
		{name: "an unnamed argument", arguments: "item_skus", want: []string{"item_skus"}},
		{name: "an argument named after a type", arguments: "item_skus integer", want: []string{"integer"}},
		{name: "modes and a default", arguments: "IN a int, OUT b app.v, INOUT c text DEFAULT 'x'", want: []string{"int", "app.v", "text"}},
		{name: "a multi-word type and an array", arguments: "d double precision, e v[]", want: []string{"double precision", "v[]"}},
		{name: "a type with modifiers", arguments: "n numeric(10,2)", want: []string{"numeric(10,2)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := routineargs.ArgumentTypes(test.arguments)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestResultTypes_NamesEveryResultType pins the types a routine's result
// names, which the routine depends on as it does on its arguments' types.
func TestResultTypes_NamesEveryResultType(t *testing.T) {
	tests := []struct {
		name    string
		returns string
		want    []string
	}{
		{name: "no result", returns: "", want: nil},
		{name: "a type", returns: "wrap", want: []string{"wrap"}},
		{name: "a set", returns: "SETOF app.v", want: []string{"app.v"}},
		{name: "a table", returns: "TABLE (id bigint, w wrap[])", want: []string{"bigint", "wrap[]"}},
		{name: "a type named like the keyword", returns: "tablet", want: []string{"tablet"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := routineargs.ResultTypes(test.returns)

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestFloatPrecisionSelectsTheRoutineOverload(t *testing.T) {
	c := qt.New(t)
	for _, tc := range []struct{ declaration, signature, inputs string }{
		{"float(1)", "real", "real"},
		{"float(24)", "real", "real"},
		{"float(25)", "double precision", "double precision"},
		{"float(53)", "double precision", "double precision"},
		{"float", "double precision", "double precision"},
		{"v float(24)", "v real", "real"},
		{"IN v FLOAT (25)", "v double precision", "double precision"},
		{"v float", "v double precision", "double precision"},
		{"v float(24) ARRAY", "v real[]", "real[]"},
		{"float ( 24 )[]", "real[]", "real[]"},
		{"v float(25)[]", "v double precision[]", "double precision[]"},
		{"float[]", "double precision[]", "double precision[]"},
	} {
		c.Assert(routineargs.Signature(tc.declaration), qt.Equals, tc.signature, qt.Commentf("%s", tc.declaration))
		c.Assert(routineargs.InputTypes(tc.declaration), qt.Equals, tc.inputs, qt.Commentf("%s", tc.declaration))
	}
}
