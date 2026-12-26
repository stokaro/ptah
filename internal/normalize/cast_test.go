package normalize_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/normalize"
)

// TestCastEnd reads the type after `::` and nothing of the expression around
// it.
func TestCastEnd(t *testing.T) {
	tests := []struct{ name, cast, rest string }{
		{name: "one word", cast: "::text", rest: " IS NOT NULL"},
		{name: "one word before a keyword", cast: "::boolean", rest: " THEN 1 ELSE 2 END"},
		{name: "one word before COLLATE", cast: "::text", rest: ` COLLATE "C"`},
		{name: "one word before an operator", cast: "::int", rest: "+1"},
		{name: "spaces around it", cast: ":: text", rest: " = a"},
		{name: "two words", cast: "::character varying", rest: " = a"},
		{name: "two words with a size", cast: "::character varying(10)", rest: " = a"},
		{name: "two words in capitals", cast: "::DOUBLE PRECISION", rest: " * 2"},
		{name: "the first word of two alone", cast: "::character", rest: " AND b"},
		{name: "four words", cast: "::timestamp with time zone", rest: " > now()"},
		{name: "a precision between the words", cast: "::timestamp(3) without time zone", rest: " AT TIME ZONE 'UTC'"},
		{name: "a precision and no zone", cast: "::timestamp(3)", rest: " AT TIME ZONE 'UTC'"},
		{name: "a precision and a scale", cast: "::numeric(10, 2)", rest: " > 1"},
		{name: "an array", cast: "::text[]", rest: " || a"},
		{name: "an array of arrays with sizes", cast: "::int[3][]", rest: " = a"},
		{name: "a schema", cast: "::app.mood", rest: " = a"},
		{name: "a quoted name in a quoted schema", cast: `::"my app"."My""Type"`, rest: " = a"},
		{name: "no type", cast: "::", rest: "1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			value := "x" + test.cast + test.rest

			end := normalize.CastEnd(value, 1)

			c.Assert(value[1:end], qt.Equals, test.cast)
			c.Assert(value[end:], qt.Equals, test.rest)
		})
	}
}

func TestSameCastType(t *testing.T) {
	tests := []struct {
		name, left, right string
		want              bool
	}{
		{name: "an alias", left: "varchar", right: "character varying", want: true},
		{name: "an alias with a size", left: "varchar(10)", right: "character varying(10)", want: true},
		{name: "another size", left: "varchar(10)", right: "varchar(20)"},
		{name: "a schema on one side", left: "mood", right: "public.mood", want: true},
		{name: "two schemas", left: "app.mood", right: "public.mood"},
		{name: "another type", left: "numeric", right: "integer"},
		{name: "an array of the type", left: "text", right: "text[]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(normalize.SameCastType(test.left, test.right), qt.Equals, test.want)
		})
	}
}
