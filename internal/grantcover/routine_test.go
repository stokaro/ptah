package grantcover_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/grantcover"
)

// routineGrant is privilege granted to role on the routine x of kind in d2,
// as the MySQL family reads it.
func routineGrant(role, privilege, kind string) catalog.Grant {
	return catalog.Grant{Role: role, Privilege: privilege, ObjectType: kind, Schema: "d2", ObjectName: "x"}
}

// onX is privilege on the routine x of kind, granted to or revoked from role.
func onX(role, privilege, kind string) schemamodel.Grant {
	return schemamodel.Grant{Role: role, Privileges: []string{privilege}, OnRoutine: "x", RoutineKind: kind}
}

// TestFindOnRoutine_HappyPath lists what keeps a revoke on the procedure x
// and what does not. A grant on the database or on every database keeps it,
// and so does a grant on the procedure that a role the revoke's role holds
// has, held or declared. A grant on the function x, which shares the name,
// is a grant on another routine and keeps nothing, and ALL names what ALL
// grants on a routine.
func TestFindOnRoutine_HappyPath(t *testing.T) {
	parent := catalog.RoleMembership{Role: "parent", Member: "r2"}
	tests := []struct {
		name       string
		desired    *schemamodel.Database
		privileges []string
		current    *catalog.Database
		want       []grantcover.Cover
	}{
		{
			name: "a grant on the database", privileges: []string{"EXECUTE"},
			current: selecting(databaseGrant("r2", "EXECUTE")),
			want:    []grantcover.Cover{{Grantee: "r2", Grant: "EXECUTE ON d2.*"}},
		},
		{
			name: "a grant on every database", privileges: []string{"EXECUTE"},
			current: readHolding(nil, catalog.WideGrant{Role: "r2", Privilege: "EXECUTE", Grant: "EXECUTE ON *.*"}),
			want:    []grantcover.Cover{{Grantee: "r2", Grant: "EXECUTE ON *.*"}},
		},
		{
			name: "a grant on the database the schema declares", privileges: []string{"EXECUTE"},
			desired: &schemamodel.Database{Grants: []schemamodel.Grant{{Role: "r2", Privileges: []string{"EXECUTE"}, OnDatabase: true}}},
			current: selecting(),
			want:    []grantcover.Cover{{Grantee: "r2", Grant: "EXECUTE ON d2.*", Declared: true}},
		},
		{
			name: "a grant on the procedure held by a role the role holds", privileges: []string{"EXECUTE"},
			current: holding(selecting(routineGrant("parent", "EXECUTE", "PROCEDURE")), parent),
			want:    []grantcover.Cover{{Grantee: "parent", Grant: "EXECUTE ON PROCEDURE x", OnTable: true}},
		},
		{
			name: "a grant on the procedure the schema declares for a role the role holds", privileges: []string{"ALL"},
			desired: &schemamodel.Database{Grants: []schemamodel.Grant{onX("parent", "EXECUTE", "PROCEDURE")}},
			current: holding(selecting(), parent),
			want:    []grantcover.Cover{{Grantee: "parent", Grant: "EXECUTE ON PROCEDURE x", OnTable: true, Declared: true}},
		},
		{
			name: "a grant on the function of the name", privileges: []string{"EXECUTE"},
			desired: &schemamodel.Database{Grants: []schemamodel.Grant{onX("parent", "EXECUTE", "FUNCTION")}},
			current: holding(selecting(routineGrant("parent", "EXECUTE", "FUNCTION")), parent),
		},
		{
			name: "a grant on the procedure held by the role itself", privileges: []string{"EXECUTE"},
			current: selecting(routineGrant("r2", "EXECUTE", "PROCEDURE")),
		},
		{
			name: "a grant on the database of a privilege a routine does not carry", privileges: []string{"ALL"},
			current: selecting(databaseGrant("r2", "SELECT")),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			covers, known := grantcover.FindOnRoutine(test.desired, test.current, "r2", test.privileges, "PROCEDURE", "x", grantcover.Target{
				AllPrivileges: listsOf("mysql"), Memberships: plannedOn("mysql", test.desired),
			})

			c.Assert(known, qt.IsTrue)
			c.Assert(covers, qt.DeepEquals, test.want)
		})
	}
}

// TestValidate_FailurePathRoutine refuses a revoke on a routine that a grant
// wider than it keeps, whether the plan creates the routine or it exists.
// Without the refusal the plan finds nothing on the routine to revoke and
// reads as synced, and the role keeps executing it.
func TestValidate_FailurePathRoutine(t *testing.T) {
	tests := []struct {
		name    string
		desired *schemamodel.Database
		current *catalog.Database
		want    string
	}{
		{
			name: "a grant on the database the schema declares",
			desired: &schemamodel.Database{
				Grants:        []schemamodel.Grant{{Role: "r2", Privileges: []string{"EXECUTE"}, OnDatabase: true}},
				RevokedGrants: []schemamodel.Grant{onX("r2", "EXECUTE", "FUNCTION")},
			},
			current: selecting(),
			want: `the schema grants EXECUTE ON d2\.\* to role "r2", which covers function x, so a revoke on the function cannot take it: ` +
				`grant the privilege on each function that needs it instead of on the database`,
		},
		{
			name:    "a grant on the database the role holds",
			desired: &schemamodel.Database{RevokedGrants: []schemamodel.Grant{onX("r2", "EXECUTE", "PROCEDURE")}},
			current: selecting(databaseGrant("r2", "EXECUTE")),
			want: `role "r2" holds EXECUTE ON d2\.\*, which covers procedure x, so a revoke on the procedure cannot take it: ` +
				`revoke EXECUTE ON d2\.\* from "r2" instead, or grant the privilege on each procedure that needs it`,
		},
		{
			name:    "a grant on the procedure to PUBLIC",
			desired: &schemamodel.Database{RevokedGrants: []schemamodel.Grant{onX("r2", "EXECUTE", "PROCEDURE")}},
			current: selecting(routineGrant("PUBLIC", "EXECUTE", "PROCEDURE")),
			want: `PUBLIC holds EXECUTE ON PROCEDURE x, which gives role "r2" the privilege on procedure x, so a revoke from "r2" cannot take it: ` +
				`revoke EXECUTE ON PROCEDURE x from PUBLIC instead`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := validate("mariadb", test.desired, test.current)

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// TestValidate_HappyPathRoutine accepts a revoke on the procedure x where the
// role holds EXECUTE on the function x alone, which is another routine. On
// Oracle it leaves a revoke on a routine alone even where a grant on every
// routine would keep the privilege: Ptah renders no grant on a routine there,
// and the renderer's refusal names that, where this one would name a cover.
func TestValidate_HappyPathRoutine(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		desired *schemamodel.Database
		current *catalog.Database
	}{
		{
			name: "a grant on the function of the name", dialect: "mysql",
			desired: &schemamodel.Database{RevokedGrants: []schemamodel.Grant{onX("r2", "EXECUTE", "PROCEDURE")}},
			current: selecting(routineGrant("r2", "EXECUTE", "FUNCTION")),
		},
		{
			name: "a grant on every routine on Oracle", dialect: "oracle",
			desired: &schemamodel.Database{RevokedGrants: []schemamodel.Grant{onX("r2", "EXECUTE", "FUNCTION")}},
			current: readHolding(nil, catalog.WideGrant{Role: "R2", Privilege: "EXECUTE", Grant: "EXECUTE ANY PROCEDURE"}),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := validate(test.dialect, test.desired, test.current)

			c.Assert(err, qt.IsNil)
		})
	}
}

// TestFindOnRoutine_RoutineGrantsUnread reports the routine grants a read
// established and says it does not know the rest, where the read saw the
// grants on every table and not those on every routine. A revoke on a table
// stays known on that read.
func TestFindOnRoutine_RoutineGrantsUnread(t *testing.T) {
	c := qt.New(t)
	current := readHolding(nil,
		catalog.WideGrant{Role: "r2", Privilege: "EXECUTE", Grant: "EXECUTE ON *.*"},
		catalog.WideGrant{Role: "r2", Privilege: "SELECT", Grant: "SELECT ON *.*"},
	)
	current.RoutineWideGrantsUnread = true
	target := grantcover.Target{AllPrivileges: listsOf("mysql")}

	covers, known := grantcover.FindOnRoutine(nil, current, "r2", []string{"EXECUTE"}, "FUNCTION", "x", target)
	onTable, tableKnown := grantcover.Find(nil, current, "r2", []string{"SELECT"}, "t3", target)

	c.Assert(known, qt.IsFalse)
	c.Assert(covers, qt.DeepEquals, []grantcover.Cover{{Grantee: "r2", Grant: "EXECUTE ON *.*"}})
	c.Assert(tableKnown, qt.IsTrue)
	c.Assert(onTable, qt.DeepEquals, []grantcover.Cover{{Grantee: "r2", Grant: "SELECT ON *.*"}})
}
