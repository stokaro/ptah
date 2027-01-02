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
		name                   string
		tables                 []schemamodel.Table
		role, privilege, table string
		scope                  tablelookup.Scope
		want                   bool
	}{
		{name: "REFERENCES to the owner of a table", tables: both, role: "APP", privilege: "REFERENCES", table: "users", scope: offline, want: true},
		{name: "ALL, which gives a user REFERENCES too", tables: both, role: "app", privilege: "ALL", table: "users", scope: offline, want: true},
		{name: "the session's schema written out", tables: both, role: "app", privilege: "references", table: "ptah.users", scope: connected, want: true},
		{name: "another privilege", tables: both, role: "app", privilege: "SELECT", table: "users", scope: offline},
		{name: "a role that owns no table", tables: both, role: "reader", privilege: "REFERENCES", table: "users", scope: offline},
		{name: "a view, which the document declares no table for", tables: both, role: "app", privilege: "REFERENCES", table: "v", scope: offline},
		{name: "a document of one schema", tables: oneSchema, role: "app", privilege: "REFERENCES", table: "users", scope: offline},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(tablelookup.IsKeyGrant(test.tables, test.role, test.privilege, test.table, test.scope), qt.Equals, test.want)
		})
	}
}
