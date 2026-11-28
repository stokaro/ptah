package publicgrantee_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/publicgrantee"
)

// toPublic is a schema granting privilege on the function f to grantee, a
// spelling of PUBLIC, and revoking it from the role r.
func toPublic(grantee string) *schemamodel.Database {
	return &schemamodel.Database{
		Grants:        []schemamodel.Grant{{Role: grantee, Privileges: []string{"EXECUTE"}, OnRoutine: "f", RoutineKind: "FUNCTION"}},
		RevokedGrants: []schemamodel.Grant{{Role: "r", Privileges: []string{"EXECUTE"}, OnRoutine: "f", RoutineKind: "FUNCTION"}},
	}
}

// TestValidate_FailurePath refuses a grant to PUBLIC, in any case, on MySQL,
// where PUBLIC names only a role and the database holds none: the GRANT would
// fail once the plan ran. Each grant is named.
func TestValidate_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		desired *schemamodel.Database
		want    string
	}{
		{
			name:    "a grant on a function",
			desired: toPublic("PUBLIC"),
			want: `the schema grants EXECUTE on FUNCTION f to PUBLIC, and mysql has no PUBLIC role that every account holds: ` +
				`the GRANT fails unless a role named PUBLIC exists; declare CREATE ROLE PUBLIC to grant to that role, ` +
				`or grant to each role that needs the privilege`,
		},
		{
			name: "two grants on tables, one spelled in lower case",
			desired: &schemamodel.Database{Grants: []schemamodel.Grant{
				{Role: "public", Privileges: []string{"SELECT"}, OnTable: "t1"},
				{Role: "r", Privileges: []string{"SELECT"}, OnTable: "t1"},
				{Role: "PUBLIC", Privileges: []string{"SELECT", "INSERT"}, OnSchema: "d1"},
			}},
			want: `(?s)the schema grants SELECT on TABLE t1 to public, and mysql has no PUBLIC role .*\n` +
				`the schema grants SELECT, INSERT on SCHEMA d1 to PUBLIC, and mysql has no PUBLIC role .*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := publicgrantee.Validate("mysql", test.desired, &catalog.Database{})

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}

// TestValidate_HappyPath accepts a grant to PUBLIC where it names a role the
// schema declares or the database holds, and on every target with a PUBLIC
// grantee, MariaDB among them. A grant to any other role is no concern of it.
func TestValidate_HappyPath(t *testing.T) {
	declared := toPublic("PUBLIC")
	declared.Roles = []schemamodel.Role{{Name: "PUBLIC"}}
	tests := []struct {
		name    string
		dialect string
		desired *schemamodel.Database
		current *catalog.Database
	}{
		{name: "a role named PUBLIC the schema declares", dialect: "mysql", desired: declared, current: &catalog.Database{}},
		{name: "a role named PUBLIC the database holds", dialect: "mysql", desired: toPublic("PUBLIC"), current: &catalog.Database{PublicIsRole: true}},
		{name: "a grant to another role", dialect: "mysql", desired: toPublic("r2"), current: &catalog.Database{}},
		{name: "no database read", dialect: "mysql", desired: toPublic("r2")},
		{name: "no declaration", dialect: "mysql", current: &catalog.Database{}},
		{name: "MariaDB", dialect: "mariadb", desired: toPublic("PUBLIC"), current: &catalog.Database{}},
		{name: "PostgreSQL", dialect: "postgres", desired: toPublic("PUBLIC"), current: &catalog.Database{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := publicgrantee.Validate(test.dialect, test.desired, test.current)

			c.Assert(err, qt.IsNil)
		})
	}
}
