package indexkey_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/indexkey"
)

// TestReadDefinition reads what pg_get_indexdef and pg_get_constraintdef print,
// where the words of a clause may stand inside a name, a string or a
// predicate.
func TestReadDefinition(t *testing.T) {
	distinct, notDistinct := new(true), new(false)
	tests := []struct {
		name, definition string
		want             indexkey.Definition
	}{
		{name: "a key with a payload", definition: "UNIQUE (email) INCLUDE (updated_at, deleted_at)",
			want: indexkey.Definition{Keys: []string{"email"}, Include: []string{"updated_at", "deleted_at"}}},
		{name: "a key column that begins with the word", definition: "UNIQUE (included_in) INCLUDE (tax)",
			want: indexkey.Definition{Keys: []string{"included_in"}, Include: []string{"tax"}}},
		{name: "letters whose upper case is longer", definition: `UNIQUE ("ɐɐɐɐ") INCLUDE (tax)`,
			want: indexkey.Definition{Keys: []string{`"ɐɐɐɐ"`}, Include: []string{"tax"}}},
		{name: "a comma in a payload name", definition: `UNIQUE (a) INCLUDE ("x,y", "q""q")`,
			want: indexkey.Definition{Keys: []string{"a"}, Include: []string{"x,y", `q"q`}}},
		{name: "a payload and the NULL clause of a constraint", definition: "UNIQUE NULLS NOT DISTINCT (email) INCLUDE (updated_at)",
			want: indexkey.Definition{Keys: []string{"email"}, Include: []string{"updated_at"}, NullsDistinct: notDistinct}},
		{name: "the NULL clause of an index", definition: "CREATE UNIQUE INDEX i ON public.t USING btree (c) INCLUDE (d) NULLS NOT DISTINCT WITH (fillfactor='70')",
			want: indexkey.Definition{Keys: []string{"c"}, Include: []string{"d"}, NullsDistinct: notDistinct}},
		{name: "NULLS DISTINCT", definition: "CREATE UNIQUE INDEX i ON public.t USING btree (c) NULLS DISTINCT",
			want: indexkey.Definition{Keys: []string{"c"}, NullsDistinct: distinct}},
		{name: "the words in a predicate", definition: "CREATE UNIQUE INDEX i ON public.t USING btree (note) WHERE (note <> 'nulls not distinct'::text)",
			want: indexkey.Definition{Keys: []string{"note"}}},
		{name: "a call named INCLUDE in a predicate", definition: `CREATE INDEX i ON public.t USING btree (a) WHERE include(b)`,
			want: indexkey.Definition{Keys: []string{"a"}}},
		{name: "a table and an index named by the words", definition: `CREATE INDEX "include" ON public.nulls USING btree (a)`,
			want: indexkey.Definition{Keys: []string{"a"}}},
		{name: "keys with commas of their own", definition: `CREATE INDEX i ON public.t USING btree (COALESCE(a, b), "x,y" DESC, ((a || ','::text)))`,
			want: indexkey.Definition{Keys: []string{"COALESCE(a, b)", `"x,y" DESC`, "((a || ','::text))"}}},
		{name: "neither clause", definition: "PRIMARY KEY (id)", want: indexkey.Definition{Keys: []string{"id"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(indexkey.ReadDefinition(test.definition, "postgres"), qt.DeepEquals, test.want)
		})
	}
}
