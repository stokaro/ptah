package postgres_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/engine/builtin/internal/dialects/postgres"
)

func TestPostgreSQLRenderer_VisitCreateRole(t *testing.T) {
	t.Run("basic role creation", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		role := ast.NewCreateRole("test_role")
		sql, err := renderer.Render(role)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Contains, "CREATE ROLE test_role WITH NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION;")
		c.Assert(sql, qt.Not(qt.Contains), "duplicate_object")
	})

	t.Run("role with login and password, which the statement names by its variable", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		role := ast.NewCreateRole("app_user").
			SetLogin(true).
			SetPassword("encrypted_password")
		sql, err := renderer.Render(role)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Contains, "CREATE ROLE app_user WITH LOGIN PASSWORD $PTAH_SECRET_PASSWORD_APP_USER")
		c.Assert(sql, qt.Contains, "NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION")
		c.Assert(sql, qt.Not(qt.Contains), "encrypted_password")
	})

	t.Run("superuser role", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		role := ast.NewCreateRole("admin_user").
			SetLogin(true).
			SetSuperuser(true)
		sql, err := renderer.Render(role)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Contains, "CREATE ROLE admin_user WITH LOGIN SUPERUSER")
		c.Assert(sql, qt.Contains, "NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION")
	})

	t.Run("role with all privileges", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		role := ast.NewCreateRole("power_user").
			SetLogin(true).
			SetSuperuser(true).
			SetCreateDB(true).
			SetCreateRole(true).
			SetReplication(true).
			SetInherit(false)
		sql, err := renderer.Render(role)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Contains, "CREATE ROLE power_user WITH LOGIN SUPERUSER CREATEDB CREATEROLE NOINHERIT REPLICATION")
	})

	t.Run("role with comment", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		role := ast.NewCreateRole("documented_role").
			SetComment("Owner's test role")
		sql, err := renderer.Render(role)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Contains, "CREATE ROLE documented_role")
		c.Assert(legacyPostgresSQL(sql), qt.Contains, "COMMENT ON ROLE documented_role IS 'Owner''s test role';")
	})
}

// A hash is named by its variable too, and no DO block wraps the statement.
func TestPostgreSQLRenderer_VisitCreateRoleNamesAHashByItsVariable(t *testing.T) {
	c := qt.New(t)
	renderer := postgres.New()
	role := ast.NewCreateRole("app_user").SetPassword("SCRAM-SHA-256$ptah_role$collision")

	sql, err := renderer.Render(role)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "PASSWORD $PTAH_SECRET_PASSWORD_APP_USER")
	c.Assert(sql, qt.Not(qt.Contains), "SCRAM-SHA-256")
	c.Assert(sql, qt.Not(qt.Contains), "DO $ptah_role$")
}

func TestPostgreSQLRenderer_VisitDropRole(t *testing.T) {
	t.Run("basic role drop", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		dropRole := ast.NewDropRole("test_role")
		sql, err := renderer.Render(dropRole)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Equals, "DROP ROLE test_role;\n")
	})

	t.Run("drop role with IF EXISTS", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		dropRole := ast.NewDropRole("test_role").SetIfExists()
		sql, err := renderer.Render(dropRole)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Equals, "DROP ROLE IF EXISTS test_role;\n")
	})

	t.Run("drop role with comment", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		dropRole := ast.NewDropRole("test_role").
			SetComment("Remove unused role")
		sql, err := renderer.Render(dropRole)

		c.Assert(err, qt.IsNil)
		lines := strings.Split(strings.TrimSpace(legacyPostgresSQL(sql)), "\n")
		c.Assert(lines[0], qt.Equals, "-- Remove unused role")
		c.Assert(lines[1], qt.Equals, "DROP ROLE test_role;")
	})
}

func TestPostgreSQLRenderer_VisitAlterRole(t *testing.T) {
	t.Run("alter role with single operation", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		alterRole := ast.NewAlterRole("test_role").
			AddOperation(ast.NewSetLoginOperation(true))
		sql, err := renderer.Render(alterRole)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Equals, "ALTER ROLE test_role LOGIN;\n")
	})

	t.Run("alter role with multiple operations", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		alterRole := ast.NewAlterRole("test_role").
			AddOperation(ast.NewSetLoginOperation(true)).
			AddOperation(ast.NewSetPasswordOperation("md5a1b2c3d4e5f6789012345678901234")).
			AddOperation(ast.NewSetCreateDBOperation(true))
		sql, err := renderer.Render(alterRole)

		c.Assert(err, qt.IsNil)
		lines := strings.Split(strings.TrimSpace(legacyPostgresSQL(sql)), "\n")
		c.Assert(lines, qt.HasLen, 3)
		c.Assert(lines[0], qt.Equals, "ALTER ROLE test_role LOGIN;")
		c.Assert(lines[1], qt.Equals, "ALTER ROLE test_role PASSWORD $PTAH_SECRET_PASSWORD_TEST_ROLE;")
		c.Assert(lines[2], qt.Equals, "ALTER ROLE test_role CREATEDB;")
	})

	t.Run("alter role with all operation types", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		alterRole := ast.NewAlterRole("test_role").
			AddOperation(ast.NewSetLoginOperation(false)).
			AddOperation(ast.NewSetPasswordOperation("SCRAM-SHA-256$4096:abcd1234$hash:signature")).
			AddOperation(ast.NewSetSuperuserOperation(true)).
			AddOperation(ast.NewSetCreateDBOperation(false)).
			AddOperation(ast.NewSetCreateRoleOperation(true)).
			AddOperation(ast.NewSetInheritOperation(false)).
			AddOperation(ast.NewSetReplicationOperation(true))
		sql, err := renderer.Render(alterRole)

		c.Assert(err, qt.IsNil)
		lines := strings.Split(strings.TrimSpace(legacyPostgresSQL(sql)), "\n")
		c.Assert(lines, qt.HasLen, 7)
		c.Assert(lines[0], qt.Equals, "ALTER ROLE test_role NOLOGIN;")
		c.Assert(lines[1], qt.Equals, "ALTER ROLE test_role PASSWORD $PTAH_SECRET_PASSWORD_TEST_ROLE;")
		c.Assert(lines[2], qt.Equals, "ALTER ROLE test_role SUPERUSER;")
		c.Assert(lines[3], qt.Equals, "ALTER ROLE test_role NOCREATEDB;")
		c.Assert(lines[4], qt.Equals, "ALTER ROLE test_role CREATEROLE;")
		c.Assert(lines[5], qt.Equals, "ALTER ROLE test_role NOINHERIT;")
		c.Assert(lines[6], qt.Equals, "ALTER ROLE test_role REPLICATION;")
	})

	t.Run("alter role with comment", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		alterRole := ast.NewAlterRole("test_role").
			AddOperation(ast.NewSetLoginOperation(true)).
			SetComment("Enable login for test role")
		sql, err := renderer.Render(alterRole)

		c.Assert(err, qt.IsNil)
		lines := strings.Split(strings.TrimSpace(legacyPostgresSQL(sql)), "\n")
		c.Assert(lines[0], qt.Equals, "-- Enable login for test role")
		c.Assert(lines[1], qt.Equals, "ALTER ROLE test_role LOGIN;")
	})

	t.Run("alter role with no operations", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		alterRole := ast.NewAlterRole("test_role")
		sql, err := renderer.Render(alterRole)

		c.Assert(err, qt.IsNil)
		c.Assert(sql, qt.Equals, "")
	})
}

func TestPostgreSQLRenderer_VisitGrantPrivilege(t *testing.T) {
	t.Run("table grant with multiple privileges", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		grant := ast.NewGrantPrivilege("app_role", "TABLE", "users", []string{"SELECT", "INSERT"}).
			SetComment("Grant application DML")
		sql, err := renderer.Render(grant)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Equals, "-- Grant application DML\nGRANT SELECT, INSERT ON TABLE users TO app_role;\n")
	})

	t.Run("schema grant with grant option", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		grant := ast.NewGrantPrivilege("app_role", "SCHEMA", "public", []string{"USAGE"}).
			SetWithOption(true)
		sql, err := renderer.Render(grant)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Equals, "GRANT USAGE ON SCHEMA public TO app_role WITH GRANT OPTION;\n")
	})
}

func TestPostgreSQLRenderer_VisitRevokePrivilege(t *testing.T) {
	t.Run("table revoke", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		revoke := ast.NewRevokePrivilege("app_role", "TABLE", "users", []string{"DELETE"})
		sql, err := renderer.Render(revoke)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Equals, "REVOKE DELETE ON TABLE users FROM app_role;\n")
	})

	t.Run("grant option revoke", func(t *testing.T) {
		c := qt.New(t)
		renderer := postgres.New()

		revoke := ast.NewRevokePrivilege("app_role", "SCHEMA", "public", []string{"USAGE"}).
			SetGrantOptionFor(true)
		sql, err := renderer.Render(revoke)

		c.Assert(err, qt.IsNil)
		c.Assert(legacyPostgresSQL(sql), qt.Equals, "REVOKE GRANT OPTION FOR USAGE ON SCHEMA public FROM app_role;\n")
	})
}

func TestPostgreSQLRenderer_DottedGrantTargets(t *testing.T) {
	for _, test := range []struct {
		kind, privilege, want string
	}{
		{"SCHEMA", "USAGE", `"my.app"`},
		{"DATABASE", "CONNECT", `"my.app"`},
		{"TABLE", "SELECT", `"my"."app"`},
	} {
		t.Run(test.kind, func(t *testing.T) {
			c := qt.New(t)
			renderer := postgres.New()
			sql, err := renderer.Render(ast.NewGrantPrivilege("app_role", test.kind, "my.app", []string{test.privilege}))
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, "GRANT "+test.privilege+" ON "+test.kind+" "+test.want+" TO ")
			sql, err = renderer.Render(ast.NewRevokePrivilege("app_role", test.kind, "my.app", []string{test.privilege}))
			c.Assert(err, qt.IsNil)
			c.Assert(sql, qt.Contains, "REVOKE "+test.privilege+" ON "+test.kind+" "+test.want+" FROM ")
		})
	}
}
