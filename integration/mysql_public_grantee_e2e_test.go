//go:build integration

package integration_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// MySQL has no grantee every account holds: PUBLIC in a GRANT names a role of
// that name, and the statement fails with Error 1410 where none exists. An
// apply refuses a declared grant to PUBLIC before it changes anything, rather
// than create the objects before it and fail on the GRANT. With the grant
// beside a revoke from another role, the refusal names PUBLIC, not a cover
// that PUBLIC would give every account. Role names compare by case, so a role
// named `public`, declared or held by the server, does not receive the grant
// either. The role `public` is the server's, so the test drops it.
func TestSchemaApplyMySQLRefusesAGrantToPublicE2E(t *testing.T) {
	tests := []struct {
		name        string
		setup       []string
		declared    string
		want        string
		wantLowered int
	}{
		{
			name:     "a grant on a table",
			declared: "CREATE TABLE t1 (id INT PRIMARY KEY);\nCREATE ROLE %[1]s;\nGRANT SELECT ON t1 TO PUBLIC;\n",
			want:     "the schema grants SELECT on TABLE t1 to PUBLIC, and mysql has no PUBLIC role that every account holds",
		},
		{
			name:     "a grant beside a declared role named public",
			declared: "CREATE TABLE t1 (id INT PRIMARY KEY);\nCREATE ROLE %[1]s;\nCREATE ROLE public;\nGRANT SELECT ON t1 TO PUBLIC;\n",
			want:     "the schema grants SELECT on TABLE t1 to PUBLIC, and mysql has no PUBLIC role that every account holds",
		},
		{
			name:        "a grant beside a role named public the server holds",
			setup:       []string{"CREATE ROLE `public`"},
			declared:    "CREATE TABLE t1 (id INT PRIMARY KEY);\nCREATE ROLE %[1]s;\nGRANT SELECT ON t1 TO PUBLIC;\n",
			want:        "the schema grants SELECT on TABLE t1 to PUBLIC, and mysql has no PUBLIC role that every account holds",
			wantLowered: 1,
		},
		{
			name: "a grant on a function beside a revoke from another role",
			declared: "CREATE FUNCTION f() RETURNS INT DETERMINISTIC RETURN 1;\nCREATE ROLE %[1]s;\n" +
				"GRANT EXECUTE ON FUNCTION f TO PUBLIC;\nREVOKE EXECUTE ON FUNCTION f FROM %[1]s;\n",
			want: "the schema grants EXECUTE on FUNCTION f to PUBLIC, and mysql has no PUBLIC role that every account holds",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newColumnGrantRunIn(c, dbtarget.MySQLAdmin, "pub_no", "DO 0", nil)
			c.Cleanup(func() {
				_, err := run.scratch.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS `public`")
				c.Check(err, qt.IsNil)
			})
			for _, statement := range test.setup {
				_, err := run.scratch.admin.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}

			applied := run.apply(c, test.declared, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(applied.Stderr, qt.Contains, test.want)
			c.Assert(objectsIn(c, run), qt.Equals, 0)
			c.Assert(accountsNamed(c, run, "public"), qt.Equals, test.wantLowered)
		})
	}
}

// A schema that declares a role named PUBLIC grants to it: the role is
// created first, the grant is held, and the next plan finds nothing to change.
// The role is the server's, so the test drops it.
func TestSchemaApplyMySQLGrantsToADeclaredPublicRoleE2E(t *testing.T) {
	c := qt.New(t)
	run := newColumnGrantRunIn(c, dbtarget.MySQLAdmin, "pub_role", "DO 0", nil)
	c.Cleanup(func() {
		_, err := run.scratch.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS PUBLIC")
		c.Check(err, qt.IsNil)
	})
	declared := "CREATE TABLE t1 (id INT PRIMARY KEY);\nCREATE ROLE %[1]s;\nCREATE ROLE PUBLIC;\nGRANT SELECT ON t1 TO PUBLIC;\n"

	applied := run.apply(c, declared, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(roleGrantLines(c, run.scratch.admin, "PUBLIC"), qt.DeepEquals, []string{
		"GRANT SELECT ON `" + run.database + "`.`t1` TO `PUBLIC`",
		"GRANT USAGE ON *.* TO `PUBLIC`",
	})

	again := run.apply(c, declared, "--dry-run")

	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// A grant to a role named public in lower case goes to that role, with or
// without backticks, since MySQL has no PUBLIC keyword and compares role names
// by case: SHOW GRANTS FOR public lists it, no role named PUBLIC is created,
// and the next plan finds nothing to change (stokaro/ptah#6869). The role is
// the server's, so the test drops it.
func TestSchemaApplyMySQLGrantsToADeclaredLowerCasePublicRoleE2E(t *testing.T) {
	tests := []struct {
		name    string
		grantee string
	}{
		{name: "unquoted", grantee: "public"},
		{name: "in backticks", grantee: "`public`"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			run := newColumnGrantRunIn(c, dbtarget.MySQLAdmin, "pub_lower", "DO 0", nil)
			c.Cleanup(func() {
				_, err := run.scratch.admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS `public`")
				c.Check(err, qt.IsNil)
			})
			declared := "CREATE TABLE t1 (id INT PRIMARY KEY);\nCREATE ROLE %[1]s;\nCREATE ROLE public;\n" +
				"GRANT SELECT ON t1 TO " + test.grantee + ";\n"

			applied := run.apply(c, declared, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
			c.Assert(roleGrantLines(c, run.scratch.admin, "`public`"), qt.DeepEquals, []string{
				"GRANT SELECT ON `" + run.database + "`.`t1` TO `public`",
				"GRANT USAGE ON *.* TO `public`",
			})
			c.Assert(accountsNamed(c, run, "PUBLIC"), qt.Equals, 0)

			again := run.apply(c, declared, "--dry-run")

			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// MariaDB has PUBLIC, and reads it unquoted in any case as the grantee every
// account holds: a grant to public is the PUBLIC grant SHOW GRANTS FOR PUBLIC
// lists, and the next plan finds nothing to change.
func TestSchemaApplyMariaDBGrantsToPublicInLowerCaseE2E(t *testing.T) {
	c := qt.New(t)
	run := newColumnGrantRunIn(c, dbtarget.MariaDBAdmin, "pub_kw", "DO 0", nil)
	c.Cleanup(func() {
		// #nosec G202 -- the database is a name this test generates.
		_, err := run.scratch.admin.ExecContext(context.Background(), "REVOKE ALL ON `"+run.database+"`.`t1` FROM PUBLIC")
		c.Check(err, qt.IsNil)
	})
	declared := "CREATE TABLE t1 (id INT PRIMARY KEY);\nCREATE ROLE %[1]s;\nGRANT SELECT ON t1 TO public;\n"

	applied := run.apply(c, declared, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(roleGrantLines(c, run.scratch.admin, "PUBLIC"), qt.Contains,
		"GRANT SELECT ON `"+run.database+"`.`t1` TO PUBLIC")
	c.Assert(accountsNamed(c, run, "public"), qt.Equals, 0)

	again := run.apply(c, declared, "--dry-run")

	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// accountsNamed is how many accounts the server holds under name, compared by
// case as the server compares it.
func accountsNamed(c *qt.C, run columnGrantRun, name string) int {
	c.Helper()
	var count int
	err := run.scratch.admin.QueryRowContext(c.Context(),
		"SELECT COUNT(*) FROM mysql.user WHERE CAST(user AS BINARY) = CAST(? AS BINARY)", name).Scan(&count)
	c.Assert(err, qt.IsNil)
	return count
}

// objectsIn is how many tables and routines the run's database holds.
func objectsIn(c *qt.C, run columnGrantRun) int {
	c.Helper()
	var count int
	err := run.scratch.admin.QueryRowContext(c.Context(), `
		SELECT (SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ?)
			 + (SELECT COUNT(*) FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA = ?)`,
		run.database, run.database).Scan(&count)
	c.Assert(err, qt.IsNil)
	return count
}
