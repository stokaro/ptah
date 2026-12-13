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

// A role the server held before the replay leaves the read, with the grants
// and memberships the server held for it, and is returned; a role the replay
// created stays, and so does a held role that something the replay created
// names, since the file needs it.
func TestLeaveOutRoles(t *testing.T) {
	heldGrant := catalog.Grant{Role: "other_app", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "elsewhere"}
	tests := []struct {
		name            string
		held, after     *catalog.Database
		wantLeftOut     []objectidentity.ID
		wantRoles       []string
		wantGrants      int
		wantMemberships int
	}{
		{
			name:        "held and unnamed",
			held:        &catalog.Database{Roles: []catalog.Role{{Name: "other_app"}}, Grants: []catalog.Grant{heldGrant}},
			after:       &catalog.Database{Roles: []catalog.Role{{Name: "app"}, {Name: "other_app"}}, Grants: []catalog.Grant{heldGrant}},
			wantLeftOut: roleIDs("other_app"), wantRoles: []string{"app"},
		},
		{
			name: "held and named by a grant the replay created",
			held: &catalog.Database{Roles: []catalog.Role{{Name: "reader"}}},
			after: &catalog.Database{Roles: []catalog.Role{{Name: "reader"}},
				Grants: []catalog.Grant{{Role: "reader", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "t1"}}},
			wantRoles: []string{"reader"}, wantGrants: 1,
		},
		{
			name: "held and named by a membership the replay created",
			held: &catalog.Database{Roles: []catalog.Role{{Name: "base"}}},
			after: &catalog.Database{Roles: []catalog.Role{{Name: "base"}, {Name: "app"}},
				RoleMemberships: []catalog.RoleMembership{{Role: "base", Member: "app"}}},
			wantRoles: []string{"base", "app"}, wantMemberships: 1,
		},
		{
			name: "held and named by an owner the replay created",
			held: &catalog.Database{Roles: []catalog.Role{{Name: "owner"}}},
			after: &catalog.Database{Roles: []catalog.Role{{Name: "owner"}},
				ObjectOwners: []catalog.ObjectOwner{{Kind: "table", Name: "t1", Owner: "owner"}}},
			wantRoles: []string{"owner"},
		},
		{
			name: "held and named by a policy",
			held: &catalog.Database{Roles: []catalog.Role{{Name: "tenant"}, {Name: "auditor"}}},
			after: &catalog.Database{Roles: []catalog.Role{{Name: "tenant"}, {Name: "auditor"}},
				RLSPolicies: []catalog.RLSPolicy{{Name: "p", Table: "t1", ToRoles: `"tenant", auditor`}}},
			wantRoles: []string{"tenant", "auditor"},
		},
		{
			name: "held with a membership the server held",
			held: &catalog.Database{Roles: []catalog.Role{{Name: "a"}, {Name: "b"}},
				RoleMemberships: []catalog.RoleMembership{{Role: "a", Member: "b"}}},
			after: &catalog.Database{Roles: []catalog.Role{{Name: "a"}, {Name: "b"}},
				RoleMemberships: []catalog.RoleMembership{{Role: "a", Member: "b"}}},
			wantLeftOut: roleIDs("a", "b"), wantRoles: make([]string, 0),
		},
		{
			name:      "nothing held",
			held:      &catalog.Database{},
			after:     &catalog.Database{Roles: []catalog.Role{{Name: "app"}}},
			wantRoles: []string{"app"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			leftOut := preexisting.LeaveOutRoles(platform.MySQL, test.held, test.after)

			c.Assert(leftOut, qt.DeepEquals, test.wantLeftOut)
			c.Assert(roleNames(test.after.Roles), qt.DeepEquals, test.wantRoles)
			c.Assert(test.after.Grants, qt.HasLen, test.wantGrants)
			c.Assert(test.after.RoleMemberships, qt.HasLen, test.wantMemberships)
		})
	}
}
