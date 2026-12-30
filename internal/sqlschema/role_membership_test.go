package sqlschema_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlschema"
)

// TestRead_RoleMembership_HappyPath reads the membership `ptah db read` prints
// for a role, `GRANT role TO member`, onto the member, as member_of declares
// it in the other schema sources. Names are folded as the dialect folds a
// role's own name, and the options a statement states are kept. Read as a
// privilege grant, the statement is refused where its ON belongs.
func TestRead_RoleMembership_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, sql string
		member             string
		memberOf           []string
		options            map[string]schemamodel.RoleMembershipOptions
	}{
		{
			name: "SQL Server", dialect: "sqlserver", sql: "CREATE ROLE [gcmm]; ALTER ROLE [gcp] ADD MEMBER [gcmm];", member: "gcmm", memberOf: []string{"gcp"},
		}, {
			name: "Oracle", dialect: "oracle", sql: "CREATE ROLE GCMM; GRANT GCP TO GCMM WITH ADMIN OPTION;", member: "GCMM", memberOf: []string{"GCP"},
			options: map[string]schemamodel.RoleMembershipOptions{"GCP": {Admin: new(true)}},
		}, {
			name: "MySQL, as db read prints it", dialect: "mysql",
			sql:    "CREATE ROLE IF NOT EXISTS `gcp`;\nCREATE ROLE IF NOT EXISTS `gcmm`;\nGRANT `gcp` TO `gcmm`;\nCREATE TABLE `items` (`id` int PRIMARY KEY);",
			member: "gcmm", memberOf: []string{"gcp"},
		},
		{
			name: "MySQL with the admin option", dialect: "mysql",
			sql:    "CREATE ROLE IF NOT EXISTS `gcmm`;\nGRANT `gcp` TO `gcmm` WITH ADMIN OPTION;",
			member: "gcmm", memberOf: []string{"gcp"},
			options: map[string]schemamodel.RoleMembershipOptions{"gcp": {Admin: new(true)}},
		},
		{
			name: "PostgreSQL folds an unquoted name", dialect: "postgres",
			sql:    "CREATE ROLE gcmm;\nGRANT Readers TO GCMM WITH INHERIT FALSE;\nGRANT \"Writers\" TO gcmm;",
			member: "gcmm", memberOf: []string{"readers", "Writers"},
			options: map[string]schemamodel.RoleMembershipOptions{"readers": {Inherit: new(false)}},
		},
		{
			name: "the same membership twice", dialect: "postgres",
			sql:    "CREATE ROLE gcmm;\nGRANT gcp TO gcmm;\nGRANT gcp TO gcmm;",
			member: "gcmm", memberOf: []string{"gcp"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), test.dialect)

			c.Assert(err, qt.IsNil)
			member := slices.IndexFunc(database.Roles, func(role schemamodel.Role) bool { return role.Name == test.member })
			c.Assert(member, qt.Not(qt.Equals), -1)
			c.Assert(database.Roles[member].MemberOf, qt.DeepEquals, test.memberOf)
			c.Assert(database.Roles[member].MemberOptions, qt.DeepEquals, test.options)
		})
	}
}

// TestRead_RoleMembership_FailurePath refuses a membership whose member the
// document does not declare before it, since the model holds a membership on
// its member, and the same membership granted again with other options.
func TestRead_RoleMembership_FailurePath(t *testing.T) {
	tests := []struct {
		name, sql, wantErr string
	}{
		{
			name: "an undeclared member", sql: "GRANT gcp TO gcmm;",
			wantErr: `(?s).*GRANT gcp TO gcmm: no CREATE ROLE before it declares role "gcmm", and a membership is declared on its member.*`,
		},
		{
			name: "a member declared after the GRANT", sql: "GRANT gcp TO gcmm;\nCREATE ROLE gcmm;",
			wantErr: `(?s).*GRANT gcp TO gcmm: no CREATE ROLE before it declares role "gcmm".*`,
		},
		{
			name: "other options", sql: "CREATE ROLE gcmm;\nGRANT gcp TO gcmm;\nGRANT gcp TO gcmm WITH ADMIN TRUE;",
			wantErr: `(?s).*GRANT gcp TO gcmm states the membership again with different options.*`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), "postgres")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(database.Roles, qt.HasLen, 0)
		})
	}
}
