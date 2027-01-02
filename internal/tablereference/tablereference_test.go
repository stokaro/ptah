package tablereference_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/tableref"
	"ptah.run/internal/tablereference"
)

// Each row reads the reference u, or a.u, from a table of schema current among
// the tables called u, whose schemas the row gives.
func TestRules_Resolve(t *testing.T) {
	noTarget := tablereference.Rules{}
	ownSchemaFirst := tablereference.Rules{DefaultSchema: "public"}
	session := tablereference.Rules{DefaultSchema: "public", Path: []string{"public", "ext"}}
	unnamed := tablereference.Rules{Path: []string{""}, BeyondPath: true}
	connected := tablereference.Rules{DefaultSchema: "ptah", Path: []string{"ptah"}, BeyondPath: true}
	folded := tablereference.Rules{DefaultSchema: "PUBLIC", Path: []string{"PUBLIC"}, Same: strings.EqualFold}
	bare := tableref.Ref{Name: "u"}
	qualified := func(schema string) tableref.Ref { return tableref.Ref{Schema: schema, Name: "u", Qualified: true} }
	tests := []struct {
		name      string
		rules     tablereference.Rules
		schemas   []string
		current   string
		reference tableref.Ref
		want      int
	}{
		{name: "no target: the table's own schema", rules: noTarget, schemas: []string{"", "app"}, current: "app", reference: bare, want: 1},
		{name: "no target: the only table of the name", rules: noTarget, schemas: []string{"app"}, current: "", reference: bare, want: 0},
		{name: "no target: two tables elsewhere", rules: noTarget, schemas: []string{"a", "b"}, current: "", reference: bare, want: -1},
		{name: "no target: a written schema is left to the caller", rules: noTarget, schemas: []string{"", "app"}, current: "", reference: qualified("app"), want: -1},
		{name: "no table of the name", rules: noTarget, current: "app", reference: bare, want: -1},
		{name: "a default schema is the schema of a bare table", rules: ownSchemaFirst, schemas: []string{"app", ""}, current: "public", reference: bare, want: 1},
		{name: "a default schema written out", rules: ownSchemaFirst, schemas: []string{"app", "public"}, current: "", reference: bare, want: 1},
		{name: "the default schema names a bare table", rules: ownSchemaFirst, schemas: []string{"app", ""}, current: "app", reference: qualified("public"), want: 1},
		{name: "a table written in the default schema goes first", rules: ownSchemaFirst, schemas: []string{"", "public"}, current: "app", reference: qualified("public"), want: 1},
		{name: "a session does not look in the table's own schema", rules: session, schemas: []string{"app"}, current: "app", reference: bare, want: -1},
		{name: "a session reads its default schema", rules: session, schemas: []string{"app", "ext", ""}, current: "app", reference: bare, want: 2},
		{name: "a session reads the next schema of its path", rules: session, schemas: []string{"app", "ext"}, current: "app", reference: bare, want: 1},
		{name: "a session of an unnamed schema reads the table without one", rules: unnamed, schemas: []string{"app", ""}, current: "app", reference: bare, want: 1},
		{name: "past an unnamed schema, the table's own", rules: unnamed, schemas: []string{"hr", "app"}, current: "app", reference: bare, want: 1},
		{name: "past an unnamed schema, the only table", rules: unnamed, schemas: []string{"app"}, current: "", reference: bare, want: 0},
		{name: "past an unnamed schema, two tables elsewhere", rules: unnamed, schemas: []string{"a", "b"}, current: "app", reference: bare, want: -1},
		{name: "past an unnamed schema, a written schema is left to the caller", rules: unnamed, schemas: []string{""}, current: "app", reference: qualified("ptah"), want: -1},
		{name: "a connected session goes before the table's own schema", rules: connected, schemas: []string{"app", "ptah"}, current: "app", reference: bare, want: 1},
		{name: "past a connected session, the table's own schema", rules: connected, schemas: []string{"hr", "app"}, current: "app", reference: bare, want: 1},
		{name: "schema names compare as the target does", rules: folded, schemas: []string{"app", "Public"}, current: "app", reference: bare, want: 1},
		{name: "schema names compare as written by default", rules: session, schemas: []string{"app", "Public"}, current: "app", reference: bare, want: -1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.rules.Resolve(test.schemas, test.current, test.reference), qt.Equals, test.want)
		})
	}
}
