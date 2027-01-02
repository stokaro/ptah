package tablelookup_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/tablelookup"
)

func TestIsKeyGrant(t *testing.T) {
	both := []schemamodel.Table{{Schema: "app", Name: "users"}, {Name: "users"}, {Schema: "app", Name: "orders"}}
	oneSchema := []schemamodel.Table{{Name: "users"}, {Name: "orders"}}
	offline, connected := tablelookup.ScopeOf("oracle", ""), tablelookup.ScopeOf("oracle", "PTAH")
	tests := []struct {
		name             string
		tables           []schemamodel.Table
		privilege, table string
		scope            tablelookup.Scope
		want             bool
	}{
		{name: "REFERENCES on a declared table", tables: both, privilege: "REFERENCES", table: "users", scope: offline, want: true},
		{name: "ALL, which gives a user REFERENCES too", tables: both, privilege: "ALL", table: "users", scope: offline, want: true},
		{name: "the session's schema written out", tables: both, privilege: "references", table: "ptah.users", scope: connected, want: true},
		{name: "another privilege", tables: both, privilege: "SELECT", table: "users", scope: offline},
		{name: "a table of another schema", tables: both, privilege: "REFERENCES", table: "app.users", scope: offline, want: true},
		{name: "a view, which the document declares no table for", tables: both, privilege: "REFERENCES", table: "v", scope: offline},
		{name: "a document of one schema", tables: oneSchema, privilege: "REFERENCES", table: "users", scope: offline, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(tablelookup.IsKeyGrant(test.tables, test.privilege, test.table, test.scope), qt.Equals, test.want)
		})
	}
}
