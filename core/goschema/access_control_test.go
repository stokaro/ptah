package goschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
)

// TestParseSource_AccessControl_HappyPath reads the attributes a YDB access
// model is declared with: a group, the groups a role is a member of, and a
// grant or a revoke on the database itself. Each is a declaration a target
// without the key refuses, so it has to arrive in the model to be refused.
func TestParseSource_AccessControl_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := parseStringAsGoFile(c, `
package test

//ptah:schema:role name="readers" group="true"
//ptah:schema:role name="app" login="true" member_of="readers, DATA-READERS"
//ptah:schema:grant role="app" privilege="CONNECT" on_database="true"
//ptah:schema:revoke role="app" privilege="DROP" on_database="true"
type Access struct{}
`)

	c.Assert(database.Roles, qt.HasLen, 2)
	c.Assert(database.Roles[0].Name, qt.Equals, "readers")
	c.Assert(database.Roles[0].Group, qt.IsTrue)
	c.Assert(database.Roles[0].MemberOf, qt.IsNil)
	c.Assert(database.Roles[1].Group, qt.IsFalse)
	c.Assert(database.Roles[1].MemberOf, qt.DeepEquals, []string{"readers", "DATA-READERS"})
	c.Assert(database.Grants, qt.HasLen, 1)
	c.Assert(database.Grants[0].OnDatabase, qt.IsTrue)
	c.Assert(database.Grants[0].TargetKey(), qt.Equals, "DATABASE")
	c.Assert(database.RevokedGrants, qt.HasLen, 1)
	c.Assert(database.RevokedGrants[0], qt.DeepEquals, schemamodel.Grant{
		StructName: "Access", Role: "app", Privileges: []string{"DROP"}, OnDatabase: true,
	})
}

// TestParseSource_ObjectGrants_HappyPath reads a grant and a revoke on each
// kind of scheme object the model lists, by the attribute the kind is declared
// with, spelled as on_table spells a table.
func TestParseSource_ObjectGrants_HappyPath(t *testing.T) {
	for _, kind := range schemamodel.GrantObjectKinds() {
		t.Run(kind.Attribute, func(t *testing.T) {
			c := qt.New(t)

			database, err := goschema.ParseSource(noOwners, "models.go", `package test

//ptah:schema:grant role="readers" privilege="SELECT ROW" `+kind.Attribute+`="app.events"
//ptah:schema:revoke role="writers" privilege="ydb.generic.write" `+kind.Attribute+`="app.events"
type Access struct{}
`)

			c.Assert(err, qt.IsNil)
			c.Assert(database.Grants, qt.DeepEquals, []schemamodel.Grant{{StructName: "Access", Role: "readers",
				Privileges: []string{"SELECT ROW"}, OnObject: "app.events", ObjectKind: kind.Kind}})
			c.Assert(database.RevokedGrants, qt.DeepEquals, []schemamodel.Grant{{StructName: "Access", Role: "writers",
				Privileges: []string{"YDB.GENERIC.WRITE"}, OnObject: "app.events", ObjectKind: kind.Kind}})
		})
	}
}

// TestParseSource_ObjectGrants_FailurePath refuses a grant that names two
// scheme objects, which one target cannot hold, rather than keeping one of
// them.
func TestParseSource_ObjectGrants_FailurePath(t *testing.T) {
	c := qt.New(t)

	database, err := goschema.ParseSource(noOwners, "models.go", `package test

//ptah:schema:grant role="readers" privilege="SELECT ROW" on_topic="app.events" on_secret="app.pw"
type Access struct{}
`)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
	c.Assert(err, qt.ErrorMatches, `.*on_topic and on_secret on //ptah:schema:grant at .* each name a target; a grant names one object.*`)
	c.Assert(database, qt.DeepEquals, schemamodel.Database{})
}

func TestParseSource_GrantTargetConflict_FailurePath(t *testing.T) {
	for _, test := range []struct{ directive, targets, names string }{
		{"grant", `on_table="t" on_schema="s"`, "on_table and on_schema"},
		{"grant", `on_table="t" on_sequence="q"`, "on_table and on_sequence"},
		{"grant", `on_table="t" on_function="f(int)"`, "on_table and on_function"},
		{"grant", `on_function="f(int)" on_procedure="p(int)"`, "on_function and on_procedure"},
		{"revoke", `on_schema="s" on_database`, "on_schema and on_database"},
		{"revoke", `on_table="t" on_topic="app.events"`, "on_table and on_topic"},
	} {
		t.Run(test.names, func(t *testing.T) {
			c := qt.New(t)
			source := "package test\n\n//ptah:schema:" + test.directive + ` role="r" privilege="SELECT" ` + test.targets + "\ntype Access struct{}\n"

			database, err := goschema.ParseSource(noOwners, "models.go", source)

			c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
			c.Check(err.Error(), qt.Contains, test.names)
			c.Check(database, qt.DeepEquals, schemamodel.Database{})
		})
	}
}

// TestParseSource_MemberOptions_HappyPath reads the options a membership
// states in parentheses after its group, in the order the groups are listed.
func TestParseSource_MemberOptions_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := parseStringAsGoFile(c, `
package test

//ptah:schema:role name="readers"
//ptah:schema:role name="app" login="true" member_of="readers(admin;inherit=false;set=true), writers"
type Access struct{}
`)

	c.Assert(database.Roles, qt.HasLen, 2)
	c.Assert(database.Roles[1].MemberOf, qt.DeepEquals, []string{"readers", "writers"})
	c.Assert(database.Roles[1].MemberOptions, qt.DeepEquals, map[string]schemamodel.RoleMembershipOptions{
		"readers": {Admin: new(true), Inherit: new(false), Set: new(true)},
	})
	c.Assert(database.Roles[0].MemberOptions, qt.IsNil)
}

// TestParseSource_MemberOfStated_HappyPath tells member_of="", which states
// that the role belongs to no role and so owns its memberships, from an absent
// attribute, which says nothing about them.
func TestParseSource_MemberOfStated_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := parseStringAsGoFile(c, `
package test

//ptah:schema:role name="stated" member_of=""
//ptah:schema:role name="silent"
//ptah:schema:role name="listed" member_of="readers"
type Access struct{}
`)

	c.Assert(database.Roles, qt.HasLen, 3)
	c.Assert(database.Roles[0].MemberOf, qt.HasLen, 0)
	c.Assert(database.Roles[0].MemberOfStated, qt.IsTrue)
	c.Assert(database.Roles[0].OwnsMemberships(), qt.IsTrue)
	c.Assert(database.Roles[1].MemberOfStated, qt.IsFalse)
	c.Assert(database.Roles[1].OwnsMemberships(), qt.IsFalse)
	c.Assert(database.Roles[2].MemberOfStated, qt.IsFalse)
	c.Assert(database.Roles[2].OwnsMemberships(), qt.IsTrue)
}

// TestParseSource_MemberOptions_FailurePath refuses an option the grammar does
// not have, naming the entry, rather than reading the group without it.
func TestParseSource_MemberOptions_FailurePath(t *testing.T) {
	c := qt.New(t)

	database, err := goschema.ParseSource(noOwners, "models.go", `package test

//ptah:schema:role name="app" member_of="readers(superuser)"
type Access struct{}
`)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrInvalidAttributeValue)
	c.Assert(err, qt.ErrorMatches, `(?s).*unknown membership option "superuser".*`)
	c.Assert(database.Roles, qt.HasLen, 0)
}
