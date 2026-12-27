package dbexprprobe

// White-box testing required: the star eligibility helper is package-local.
// The exported probe resolves a view only through a database transaction.

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestUnresolvedViewStarRequiresOneUnchangedQualifiedTable(t *testing.T) {
	tests := []struct {
		name string
		body string
		want bool
	}{
		{name: "unchanged table inside a CTE", body: `WITH users AS (SELECT * FROM "app".users WHERE active) SELECT id FROM users`},
		{name: "unchanged table at top level", body: `SELECT * FROM APP.users`},
		{name: "table with a changed column list", body: `SELECT * FROM app.accounts`, want: true},
		{name: "unqualified source", body: `SELECT * FROM users`, want: true},
		{name: "joined source", body: `SELECT * FROM app.users JOIN app.accounts USING (id)`, want: true},
		{name: "comma join", body: `SELECT * FROM app.users, app.accounts`, want: true},
		{name: "function source", body: `SELECT * FROM app.users()`, want: true},
		{name: "outer star reads the CTE", body: `WITH users AS (SELECT * FROM app.users) SELECT * FROM users`, want: true},
	}
	unchanged := func(schema, name string) bool { return schema == "app" && name == "users" }
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Check(unresolvedViewStar(test.body, "postgres", unchanged), qt.Equals, test.want)
		})
	}
}
