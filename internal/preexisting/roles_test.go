package preexisting_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/preexisting"
)

// roleNames lists the names of roles.
func roleNames(roles []catalog.Role) []string {
	names := make([]string, 0, len(roles))
	for _, role := range roles {
		names = append(names, role.Name)
	}
	return names
}

// roleIDs builds the role identities of names under MySQL's rules.
func roleIDs(names ...string) []objectidentity.ID {
	builder := objectidentity.NewBuilder(identifier.ForDialect(platform.MySQL))
	ids := make([]objectidentity.ID, 0, len(names))
	for _, name := range names {
		ids = append(ids, builder.Role(name))
	}
	return ids
}

// roles builds a role of each name.
func roles(names ...string) []catalog.Role {
	out := make([]catalog.Role, 0, len(names))
	for _, name := range names {
		out = append(out, catalog.Role{Name: name})
	}
	return out
}

// selectOn is a SELECT grant on table to role.
func selectOn(role, table string) catalog.Grant {
	return catalog.Grant{Role: role, Privilege: "SELECT", ObjectType: "TABLE", ObjectName: table}
}

// A role the server held before the replay leaves the read, with its grants
// and memberships, and is returned, unless the history names it or something
// the replay created refers to it. A role the replay created stays. The held
// read of a second run on the same server lists the history's roles, their
// memberships and, on MySQL and MariaDB, their table grants, so none of those
// keeps a role by itself.
func TestLeaveOutRoles(t *testing.T) {
	tests := []struct {
		name            string
		history         []string
		held, after     *catalog.Database
		wantLeftOut     []objectidentity.ID
		wantRoles       []string
		wantGrants      int
		wantMemberships int
	}{
		{
			name:    "held and unnamed",
			history: []string{"CREATE TABLE t1 (id int PRIMARY KEY);"},
			held:    &catalog.Database{Roles: roles("other_app"), Grants: []catalog.Grant{selectOn("other_app", "elsewhere")}},
			after: &catalog.Database{Tables: []catalog.Table{{Name: "t1"}}, Roles: roles("app", "other_app"),
				Grants: []catalog.Grant{selectOn("other_app", "elsewhere")}},
			wantLeftOut: roleIDs("other_app"), wantRoles: []string{"app"},
		},
		{
			name:      "held and created again with IF NOT EXISTS",
			history:   []string{"CREATE ROLE IF NOT EXISTS ptah_r2;"},
			held:      &catalog.Database{Roles: roles("ptah_r2")},
			after:     &catalog.Database{Roles: roles("ptah_r2")},
			wantRoles: []string{"ptah_r2"},
		},
		{
			name:    "held with the grant a table drop left, granted again",
			history: []string{"CREATE TABLE t1 (id int PRIMARY KEY);\nCREATE ROLE IF NOT EXISTS ptah_r1;\nGRANT SELECT ON t1 TO `ptah_r1`;"},
			held:    &catalog.Database{Roles: roles("ptah_r1"), Grants: []catalog.Grant{selectOn("ptah_r1", "t1")}},
			after: &catalog.Database{Tables: []catalog.Table{{Name: "t1"}}, Roles: roles("ptah_r1"),
				Grants: []catalog.Grant{selectOn("ptah_r1", "t1")}},
			wantRoles: []string{"ptah_r1"}, wantGrants: 1,
		},
		{
			name:      "held and named in another letter case inside a string",
			history:   []string{"GRANT SELECT ON t1 TO 'READER'@'%';"},
			held:      &catalog.Database{Roles: roles("Reader")},
			after:     &catalog.Database{Roles: roles("Reader")},
			wantRoles: []string{"Reader"},
		},
		{
			name:        "held and only part of a longer word",
			history:     []string{"CREATE TABLE application (reader_id int);\nCREATE ROLE app2;"},
			held:        &catalog.Database{Roles: roles("app", "reader")},
			after:       &catalog.Database{Roles: roles("app", "reader", "app2")},
			wantLeftOut: roleIDs("app", "reader"), wantRoles: []string{"app2"},
		},
		{
			name:      "held and named after a longer word that holds the name",
			history:   []string{"CREATE TABLE app_users (id int);\nCREATE ROLE IF NOT EXISTS app;"},
			held:      &catalog.Database{Roles: roles("app")},
			after:     &catalog.Database{Tables: []catalog.Table{{Name: "app_users"}}, Roles: roles("app")},
			wantRoles: []string{"app"},
		},
		{
			name:        "held and only the end of a longer word",
			history:     []string{"CREATE TABLE my_app (id int);"},
			held:        &catalog.Database{Roles: roles("app")},
			after:       &catalog.Database{Tables: []catalog.Table{{Name: "my_app"}}, Roles: roles("app")},
			wantLeftOut: roleIDs("app"), wantRoles: make([]string, 0),
		},
		{
			name: "held, unnamed, granted on a view the replay created",
			held: &catalog.Database{Roles: roles("dba")},
			after: &catalog.Database{Views: []catalog.View{{Name: "v1"}}, Roles: roles("dba"),
				Grants: []catalog.Grant{{Role: "dba", Privilege: "SELECT", ObjectType: "VIEW", ObjectName: "v1"}}},
			wantRoles: []string{"dba"}, wantGrants: 1,
		},
		{
			name: "held, unnamed, granted on a view the server held",
			held: &catalog.Database{Views: []catalog.View{{Name: "kept"}}, Roles: roles("dba")},
			after: &catalog.Database{Views: []catalog.View{{Name: "kept"}}, Roles: roles("dba"),
				Grants: []catalog.Grant{{Role: "dba", Privilege: "SELECT", ObjectType: "VIEW", ObjectName: "kept"}}},
			wantLeftOut: roleIDs("dba"), wantRoles: make([]string, 0),
		},
		{
			name:      "held, unnamed, granted on a table the replay created",
			held:      &catalog.Database{Roles: roles("dba")},
			after:     &catalog.Database{Tables: []catalog.Table{{Name: "t1"}}, Roles: roles("dba"), Grants: []catalog.Grant{selectOn("dba", "t1")}},
			wantRoles: []string{"dba"}, wantGrants: 1,
		},
		{
			name: "held, unnamed, granted on a table the server held",
			held: &catalog.Database{Tables: []catalog.Table{{Name: "kept"}}, Roles: roles("dba")},
			after: &catalog.Database{Tables: []catalog.Table{{Name: "kept"}}, Roles: roles("dba"),
				Grants: []catalog.Grant{selectOn("dba", "kept")}},
			wantLeftOut: roleIDs("dba"), wantRoles: make([]string, 0),
		},
		{
			name: "held, unnamed, owner of an object the replay created",
			held: &catalog.Database{Roles: roles("owner")},
			after: &catalog.Database{Roles: roles("owner"),
				ObjectOwners: []catalog.ObjectOwner{{Kind: "table", Schema: "public", Name: "t1", Owner: "owner"}}},
			wantRoles: []string{"owner"},
		},
		{
			name: "held, unnamed, owner of an object the server held",
			held: &catalog.Database{Roles: roles("owner"),
				ObjectOwners: []catalog.ObjectOwner{{Kind: "schema", Name: "public", Owner: "owner"}}},
			after: &catalog.Database{Roles: roles("owner"),
				ObjectOwners: []catalog.ObjectOwner{{Kind: "schema", Name: "public", Owner: "owner"}}},
			wantLeftOut: roleIDs("owner"), wantRoles: make([]string, 0),
		},
		{
			name: "held, unnamed, named by a policy",
			held: &catalog.Database{Roles: roles("tenant", "auditor")},
			after: &catalog.Database{Roles: roles("tenant", "auditor"),
				RLSPolicies: []catalog.RLSPolicy{{Name: "p", Table: "t1", ToRoles: `"tenant", auditor`}}},
			wantRoles: []string{"tenant", "auditor"},
		},
		{
			name:    "a held member of a role the replay created",
			history: []string{"CREATE ROLE base;"},
			held:    &catalog.Database{Roles: roles("member")},
			after: &catalog.Database{Roles: roles("base", "member"),
				RoleMemberships: []catalog.RoleMembership{{Role: "base", Member: "member"}}},
			wantLeftOut: roleIDs("member"), wantRoles: []string{"base"},
		},
		{
			name:    "a membership of a held role the history does not name",
			history: []string{"CREATE ROLE IF NOT EXISTS member;"},
			held: &catalog.Database{Roles: roles("base", "member"),
				RoleMemberships: []catalog.RoleMembership{{Role: "base", Member: "member"}}},
			after: &catalog.Database{Roles: roles("base", "member"),
				RoleMemberships: []catalog.RoleMembership{{Role: "base", Member: "member"}}},
			wantLeftOut: roleIDs("base"), wantRoles: []string{"member"},
		},
		{
			name:    "a membership the history grants between two held roles",
			history: []string{"CREATE ROLE IF NOT EXISTS base, member;\nGRANT base TO member;"},
			held: &catalog.Database{Roles: roles("base", "member"),
				RoleMemberships: []catalog.RoleMembership{{Role: "base", Member: "member"}}},
			after: &catalog.Database{Roles: roles("base", "member"),
				RoleMemberships: []catalog.RoleMembership{{Role: "base", Member: "member"}}},
			wantRoles: []string{"base", "member"}, wantMemberships: 1,
		},
		{
			name:      "nothing held",
			held:      &catalog.Database{},
			after:     &catalog.Database{Roles: roles("app")},
			wantRoles: []string{"app"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			leftOut := preexisting.LeaveOutRoles(platform.MySQL, test.history, test.held, test.after)

			c.Assert(leftOut, qt.DeepEquals, test.wantLeftOut)
			c.Assert(roleNames(test.after.Roles), qt.DeepEquals, test.wantRoles)
			c.Assert(test.after.Grants, qt.HasLen, test.wantGrants)
			c.Assert(test.after.RoleMemberships, qt.HasLen, test.wantMemberships)
		})
	}
}
