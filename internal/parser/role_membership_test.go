package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// membership is one GrantRoleMembershipNode as the tests compare it, with
// each option spelled as "", "true" or "false".
type membership struct {
	Role, Member, Admin, Inherit, Set string
}

// optionText spells an option of a node as membership does.
func optionText(option *bool) string {
	if option == nil {
		return ""
	}
	if *option {
		return "true"
	}
	return "false"
}

// parsedMemberships parses sql as dialect and returns every statement as a
// membership; a statement of another kind fails the test.
func parsedMemberships(c *qt.C, dialect, sql string) []membership {
	c.Helper()
	statements, err := parser.NewParser(sql, parser.WithDialect(dialect)).Parse()
	c.Assert(err, qt.IsNil)
	got := make([]membership, 0, len(statements.Statements))
	for _, statement := range statements.Statements {
		node, ok := statement.(*ast.GrantRoleMembershipNode)
		c.Assert(ok, qt.IsTrue, qt.Commentf("%T", statement))
		got = append(got, membership{node.Role, node.Member, optionText(node.Admin), optionText(node.Inherit), optionText(node.Set)})
	}
	return got
}

// TestParserGrantRoleMembership_HappyPath reads a GRANT that names no object as
// a grant of a role, in the spellings `ptah db read` prints for a membership:
// MySQL's backquoted names and WITH ADMIN OPTION, and PostgreSQL 16's option
// list. A list of roles and members grants each role to each member. Read as a
// privilege grant, the role name is taken for a privilege and the statement is
// refused where ON belongs.
func TestParserGrantRoleMembership_HappyPath(t *testing.T) {
	tests := []struct {
		name, dialect, sql string
		want               []membership
	}{
		{
			name: "MySQL, as db read prints it", dialect: platform.MySQL, sql: "GRANT `gcp` TO `gcmm`;",
			want: []membership{{Role: "`gcp`", Member: "`gcmm`"}},
		},
		{
			name: "MySQL, with the admin option", dialect: platform.MySQL, sql: "GRANT `gcp` TO `gcmm` WITH ADMIN OPTION;",
			want: []membership{{Role: "`gcp`", Member: "`gcmm`", Admin: "true"}},
		},
		{
			name: "PostgreSQL", dialect: platform.Postgres, sql: "GRANT gcp TO gcmm;",
			want: []membership{{Role: "gcp", Member: "gcmm"}},
		},
		{
			name: "PostgreSQL 16 options", dialect: platform.Postgres,
			sql:  `GRANT "gcp" TO "gcmm" WITH ADMIN TRUE, INHERIT FALSE, SET OPTION;`,
			want: []membership{{Role: `"gcp"`, Member: `"gcmm"`, Admin: "true", Inherit: "false", Set: "true"}},
		},
		{
			name: "lists of roles and members", dialect: platform.Postgres, sql: "GRANT a, b TO m, n WITH ADMIN FALSE;",
			want: []membership{
				{Role: "a", Member: "m", Admin: "false"}, {Role: "a", Member: "n", Admin: "false"},
				{Role: "b", Member: "m", Admin: "false"}, {Role: "b", Member: "n", Admin: "false"},
			},
		},
		{
			name: "a role named like a keyword, quoted", dialect: platform.Postgres, sql: `GRANT "on" TO m;`,
			want: []membership{{Role: `"on"`, Member: "m"}},
		},
		{
			name: "a role called all, quoted", dialect: platform.Postgres, sql: `GRANT "all" TO m;`,
			want: []membership{{Role: `"all"`, Member: "m"}},
		},
		{
			name: "a MySQL role named like a privilege, quoted", dialect: platform.MySQL, sql: "GRANT `select` TO `m`;",
			want: []membership{{Role: "`select`", Member: "`m`"}},
		},
		{
			name: "PostgreSQL reads a privilege word as a role", dialect: platform.Postgres, sql: "GRANT select TO m;",
			want: []membership{{Role: "select", Member: "m"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(parsedMemberships(c, test.dialect, test.sql), qt.DeepEquals, test.want)
		})
	}
}

// TestParserGrantRoleMembership_PrivilegesStayPrivileges is the control: a
// GRANT that reaches ON before TO is a privilege grant, whatever its first
// word is, and a TO inside a column list does not count, so a column called to
// is a column.
func TestParserGrantRoleMembership_PrivilegesStayPrivileges(t *testing.T) {
	tests := []struct {
		name, sql           string
		privileges, columns []string
	}{
		{name: "a column list", sql: `GRANT SELECT (a, b) ON t TO gcmm;`, privileges: []string{"SELECT"}, columns: []string{"a", "b"}},
		{name: "a column called to", sql: `GRANT UPDATE (to) ON t TO gcmm;`, privileges: []string{"UPDATE"}, columns: []string{"to"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(platform.Postgres)).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			grant, ok := statements.Statements[0].(*ast.GrantPrivilegeNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(grant.Role, qt.Equals, "gcmm")
			c.Assert(grant.Privileges, qt.DeepEquals, test.privileges)
			c.Assert(grant.Columns, qt.DeepEquals, test.columns)
		})
	}
}

// TestParserGrantRoleMembership_FailurePath refuses what the statement cannot
// say here: a grantor, an option that is not one of the three, an option
// stated twice, a value other than OPTION, TRUE or FALSE, and a role written
// as an unquoted word the target reads as a privilege. Read as a role, `GRANT
// ALL TO app` plans a membership in a role called all. A target that plans no
// memberships reads every GRANT as a grant of privileges and refuses one
// without ON.
func TestParserGrantRoleMembership_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, sql, wantErr string
	}{
		{
			name: "GRANTED BY", dialect: platform.Postgres, sql: "GRANT gcp TO gcmm GRANTED BY postgres;",
			wantErr: `line 1, column 19: GRANT \.\.\. GRANTED BY is not supported: memberships are not keyed by grantor here`,
		},
		{
			name: "an unknown option", dialect: platform.Postgres, sql: "GRANT gcp TO gcmm WITH GRANT OPTION;",
			wantErr: `line 1, column 24: unknown role membership option GRANT: expected ADMIN, INHERIT or SET`,
		},
		{
			name: "an option twice", dialect: platform.Postgres, sql: "GRANT gcp TO gcmm WITH ADMIN TRUE, ADMIN FALSE;",
			wantErr: `line 1, column 36: role membership option ADMIN is stated twice`,
		},
		{
			name: "an option value", dialect: platform.Postgres, sql: "GRANT gcp TO gcmm WITH INHERIT MAYBE;",
			wantErr: `line 1, column 32: expected OPTION, TRUE or FALSE after INHERIT, got MAYBE`,
		},
		{
			name: "ALL on PostgreSQL", dialect: platform.Postgres, sql: "GRANT ALL TO app;",
			wantErr: `line 1, column 7: GRANT ALL TO \.\.\. names no object: ALL is a privilege here, which GRANT gives ON an object; to grant a role of that name, quote it`,
		},
		{
			name: "ALL PRIVILEGES on PostgreSQL", dialect: platform.Postgres, sql: "GRANT ALL PRIVILEGES TO app;",
			wantErr: `line 1, column 7: GRANT ALL TO \.\.\. names no object: .*`,
		},
		{
			name: "ALL on MySQL", dialect: platform.MySQL, sql: "GRANT all TO `app`;",
			wantErr: `line 1, column 7: GRANT all TO \.\.\. names no object: ALL is a privilege here, .*`,
		},
		{
			name: "SELECT on MySQL", dialect: platform.MySQL, sql: "GRANT SELECT TO `app`;",
			wantErr: `line 1, column 7: GRANT SELECT TO \.\.\. names no object: SELECT is a privilege here, .*`,
		},
		{
			name: "a privilege word after a role on MySQL", dialect: platform.MySQL, sql: "GRANT `r`, usage TO `app`;",
			wantErr: `line 1, column 12: GRANT usage TO \.\.\. names no object: USAGE is a privilege here, .*`,
		},
		{
			name: "MariaDB, which plans no memberships", dialect: platform.MariaDB, sql: "GRANT `gcp` TO `gcmm`;",
			wantErr: `line 1, column 13: expected ',' or ON in GRANT privileges`,
		},
		{
			name: "SQL Server membership requires ALTER ROLE", dialect: platform.SQLServer, sql: "GRANT CONNECT TO app;",
			wantErr: `line 1, column 15: expected ',' or ON in GRANT privileges`,
		},
		{
			name: "Oracle system privileges do not name a role", dialect: platform.Oracle, sql: "GRANT CREATE SESSION TO app;",
			wantErr: `line 1, column 14: expected TO after the roles GRANT grants: expected 'TO', got 'SESSION'`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
