package schema

// White-box testing required: the grants a report adds are read from a live
// ClickHouse server; the live test covers the command, and this one each row.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
)

func wildcardRead() *catalog.Database {
	return &catalog.Database{
		Tables: []catalog.Table{{Name: "logs_a"}, {Name: "logs_b"}, {Name: "orders"}},
		Views:  []catalog.View{{Name: "logs_v"}},
		Grants: []catalog.Grant{
			{Role: "r", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "orders"},
			{Role: "r", Privilege: "INSERT", ObjectType: "TABLE", ObjectName: "logs_", Wildcard: true, WithOption: true},
			{Role: "r", Privilege: "SELECT", ObjectType: "SCHEMA", ObjectName: "app", Wildcard: true},
			{Role: "r", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "logs_", Wildcard: true, IsPartialRevoke: true},
			{Role: "r", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "gone_", UndescribedObject: true},
			{Role: "r", Privilege: "EXECUTE", ObjectType: "PACKAGE", ObjectName: "pkg", UndescribedObject: true},
		},
	}
}

func TestWithUndescribedGrants(t *testing.T) {
	c := qt.New(t)
	described := []schemamodel.Grant{{Role: "r", Privileges: []string{"SELECT"}, OnTable: "orders"}}

	c.Assert(withUndescribedGrants(described, wildcardRead()), qt.DeepEquals, []schemamodel.Grant{
		{Role: "r", Privileges: []string{"SELECT"}, OnTable: "orders"},
		{Role: "r", Privileges: []string{"INSERT"}, OnTable: "logs_*", WithOption: true},
		{Role: "r", Privileges: []string{"SELECT"}, OnSchema: "app*"},
		{Role: "r", Privileges: []string{"SELECT"}, OnTable: "gone_"},
	})
}

func TestWithoutWildcards(t *testing.T) {
	c := qt.New(t)
	live := wildcardRead()
	live.Grants = live.Grants[:2]

	insert := catalog.Grant{Role: "r", Privilege: "INSERT", ObjectType: "TABLE", WithOption: true}
	first, second, third := insert, insert, insert
	first.ObjectName, second.ObjectName, third.ObjectName = "logs_a", "logs_b", "logs_v"
	c.Assert(withoutWildcards(live).Grants, qt.DeepEquals, []catalog.Grant{live.Grants[0], first, second, third})
	c.Assert(live.Grants, qt.HasLen, 2)
}

func TestWithUndescribedHolders(t *testing.T) {
	c := qt.New(t)
	live := wildcardRead()
	live.Roles = []catalog.Role{{Name: "app"}}
	live.RolesOutOfScope = []catalog.Role{{Name: "other"}, {Name: "r"}}

	got := withUndescribedHolders(live)

	c.Assert(got.Roles, qt.DeepEquals, []catalog.Role{{Name: "app"}, {Name: "r"}})
	c.Assert(got.RolesOutOfScope, qt.DeepEquals, []catalog.Role{{Name: "other"}})
	c.Assert(live.RolesOutOfScope, qt.HasLen, 2)
}
