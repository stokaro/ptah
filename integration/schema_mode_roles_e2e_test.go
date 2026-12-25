//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// schemaModeObjects creates one object of each kind Ptah plans for, in a
// database of its own, beside a grant to the role the roles file declares.
var schemaModeObjects = []string{
	"CREATE SCHEMA app",
	"CREATE TABLE app.t (id integer PRIMARY KEY)",
	"CREATE TABLE keep (id integer PRIMARY KEY)",
	"INSERT INTO keep VALUES (1)",
	"CREATE VIEW kv AS SELECT id FROM keep",
	"CREATE MATERIALIZED VIEW mv AS SELECT id FROM keep",
	"CREATE TYPE en AS ENUM ('a')",
	"CREATE DOMAIN dm AS integer",
	"CREATE TYPE cp AS (a integer)",
	"CREATE TYPE rg AS RANGE (subtype = int4)",
	"CREATE SEQUENCE sq",
	"CREATE FUNCTION f1() RETURNS integer LANGUAGE sql AS 'SELECT 1'",
	"CREATE PROCEDURE pr() LANGUAGE sql AS 'SELECT 1'",
	"CREATE FUNCTION tf() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
	"CREATE TRIGGER tr BEFORE INSERT ON keep FOR EACH ROW EXECUTE FUNCTION tf()",
	"ALTER TABLE keep ENABLE ROW LEVEL SECURITY",
	"CREATE POLICY pp ON keep USING (true)",
	"CREATE EXTENSION IF NOT EXISTS citext",
}

// schemaModeInventory reads back what the database holds of those kinds, the
// grants on them included, so any statement an apply ran shows up.
const schemaModeInventory = `SELECT string_agg(item, ',' ORDER BY item) FROM (
	SELECT 'relation:' || n.nspname || '.' || c.relname || ':' || c.relkind::text
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname IN ('public', 'app')
	UNION ALL SELECT 'type:' || t.typname FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
		WHERE n.nspname = 'public' AND t.typtype IN ('d', 'e', 'c', 'r')
	UNION ALL SELECT 'routine:' || p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = 'public'
	UNION ALL SELECT 'policy:' || polname FROM pg_policy
	UNION ALL SELECT 'trigger:' || tgname FROM pg_trigger WHERE NOT tgisinternal
	UNION ALL SELECT 'extension:' || extname FROM pg_extension
	UNION ALL SELECT 'acl:' || coalesce(array_to_string(relacl, ';'), '') FROM pg_class WHERE relname = 'keep'
	UNION ALL SELECT 'nsacl:' || coalesce(array_to_string(nspacl, ';'), '') FROM pg_namespace WHERE nspname = 'app'
) AS items(item)`

// schemaModeFixture creates a role, a target database holding statements, and
// an empty dev database, and writes a project that declares the role and nothing
// else under the given mode body. It returns the project directory, the role,
// and a connection to the target.
func schemaModeFixture(c *qt.C, mode string, statements []string) (dir, role string, conn *sql.DB) {
	c.Helper()
	adminURL := dbtarget.URL(c, dbtarget.PostgreSQL)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := sql.Open("pgx", adminURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = admin.Close() })

	role = fmt.Sprintf("ptah_mode_reader_%d", time.Now().UnixNano())
	_, err = admin.ExecContext(ctx, "CREATE ROLE "+quoteE2EIdent(role))
	c.Assert(err, qt.IsNil)
	// Registered before the databases, so it runs after they are dropped and the
	// role no longer holds a grant.
	c.Cleanup(func() {
		_, dropErr := admin.ExecContext(context.Background(), "DROP ROLE IF EXISTS "+quoteE2EIdent(role))
		c.Check(dropErr, qt.IsNil)
	})

	urls := make([]string, 0, 2)
	for _, kind := range []string{"target", "dev"} {
		name := fmt.Sprintf("ptah_schema_mode_%s_%d", kind, time.Now().UnixNano())
		createE2EDatabase(c, ctx, admin, name)
		c.Cleanup(func() { dropE2EDatabase(c, context.Background(), admin, name) })
		urls = append(urls, replaceDatabaseName(c, adminURL, name))
	}

	conn, err = sql.Open("pgx", urls[0])
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = conn.Close() })
	for _, statement := range statements {
		_, err = conn.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil, qt.Commentf("statement %q", statement))
	}

	dir = c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "atlas.hcl"), fmt.Appendf(nil, `env "roles" {
  url = %q
  dev = %q
  schema {
    src = "file://roles.hcl"
    mode {
%s    }
  }
}
`, urls[0], urls[1], mode), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "roles.hcl"), fmt.Appendf(nil, "role %q {}\n", role), 0o600), qt.IsNil)
	return dir, role, conn
}

func schemaModeInventoryOf(c *qt.C, conn *sql.DB) string {
	c.Helper()
	var inventory string
	c.Assert(conn.QueryRowContext(c.Context(), schemaModeInventory).Scan(&inventory), qt.IsNil)
	return inventory
}

// TestSchemaModeRolesOnlyApplyE2E applies an env that manages roles alone over a
// PostgreSQL database holding one object of each kind, with a roles file that
// declares nothing else, and reads the catalog back: nothing changed.
func TestSchemaModeRolesOnlyApplyE2E(t *testing.T) {
	compatArgs := []string{"schema", "apply", "--env", "roles", "--auto-approve"}
	nativeArgs := []string{
		"schema", "apply", "--config", "atlas.hcl", "--env", "roles", "--schema-file", "roles.hcl", "--auto-approve",
	}
	for _, test := range []struct {
		name   string
		binary clirun.Target
		args   []string
		mode   string
	}{
		{name: "objects off", binary: clirun.Compat, args: compatArgs, mode: "objects = false\nroles = true\n"},
		{
			name: "the Atlas example", binary: clirun.Compat, args: compatArgs,
			mode: "schemas = false\nobjects = false\nroles = true\n",
		},
		{
			name: "each kind off", binary: clirun.Compat, args: compatArgs,
			mode: "tables = false\nviews = false\ntypes = false\nfuncs = false\ntriggers = false\nobjects = false\n",
		},
		{name: "native", binary: clirun.Ptah, args: nativeArgs, mode: "objects = false\nroles = true\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir, role, conn := schemaModeFixture(c, test.mode, schemaModeObjects)
			grantee := quoteE2EIdent(role)
			for _, grant := range []string{"GRANT SELECT ON keep TO " + grantee, "GRANT USAGE ON SCHEMA app TO " + grantee} {
				_, err := conn.ExecContext(c.Context(), grant)
				c.Assert(err, qt.IsNil)
			}
			before := schemaModeInventoryOf(c, conn)

			apply := clirun.Run(c, test.binary, clirun.Options{Dir: dir}, test.args...)

			c.Assert(apply.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", apply.Stdout, apply.Stderr))
			c.Assert(apply.Stdout, qt.Contains, "no changes to be made")
			c.Assert(apply.Stderr, qt.Not(qt.Contains), "ignored")
			c.Assert(schemaModeInventoryOf(c, conn), qt.Equals, before)
		})
	}
}

// TestSchemaModeRolesOnlyDiffE2E is the control: a role the database lacks is
// still planned, and it is all the env plans.
func TestSchemaModeRolesOnlyDiffE2E(t *testing.T) {
	c := qt.New(t)
	dir, role, _ := schemaModeFixture(c, "objects = false\nroles = true\n", schemaModeObjects)
	missing := role + "_new"
	c.Assert(os.WriteFile(filepath.Join(dir, "roles.hcl"),
		fmt.Appendf(nil, "role %q {}\nrole %q {}\n", role, missing), 0o600), qt.IsNil)

	diff := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"schema", "diff", "--env", "roles", "--from", "env://url", "--to", "file://roles.hcl",
		"--format", "{{ sql . }}")

	c.Assert(diff.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", diff.Stderr))
	c.Assert(diff.Stdout, qt.Matches, fmt.Sprintf(`(?s)(--[^\n]*\n)?CREATE ROLE "%s"[^\n]*;\n?`, missing))
}

// TestSchemaModeObjectsOffKeepsTablesApplyE2E applies objects = false without
// roles = true: the column the desired schema adds is planned and applied, and
// the sequence it does not declare stays.
func TestSchemaModeObjectsOffKeepsTablesApplyE2E(t *testing.T) {
	c := qt.New(t)
	dir, _, conn := schemaModeFixture(c, "objects = false\n", []string{
		"CREATE TABLE keep (id integer PRIMARY KEY)",
		"CREATE SEQUENCE sq",
	})
	c.Assert(os.WriteFile(filepath.Join(dir, "schema.sql"),
		[]byte("CREATE TABLE keep (id integer PRIMARY KEY, note text);\n"), 0o600), qt.IsNil)

	apply := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir},
		"schema", "apply", "--env", "roles", "--to", "file://schema.sql", "--auto-approve")

	c.Assert(apply.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", apply.Stdout, apply.Stderr))
	c.Assert(schemaModeInventoryOf(c, conn), qt.Contains, "relation:public.sq:S")
	var columns string
	c.Assert(conn.QueryRowContext(c.Context(), `SELECT string_agg(column_name, ',' ORDER BY ordinal_position)
		FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'keep'`).Scan(&columns), qt.IsNil)
	c.Assert(columns, qt.Equals, "id,note")
}

// TestSchemaModeTypesOffApplyE2E leaves domains, composite types and ranges
// alone, as it leaves enums, under types = false.
func TestSchemaModeTypesOffApplyE2E(t *testing.T) {
	c := qt.New(t)
	dir, _, conn := schemaModeFixture(c, "types = false\n", []string{
		"CREATE TYPE en AS ENUM ('a')",
		"CREATE DOMAIN dm AS integer",
		"CREATE TYPE cp AS (a integer)",
		"CREATE TYPE rg AS RANGE (subtype = int4)",
	})
	before := schemaModeInventoryOf(c, conn)

	apply := clirun.Run(c, clirun.Compat, clirun.Options{Dir: dir}, "schema", "apply", "--env", "roles", "--auto-approve")

	c.Assert(apply.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", apply.Stdout, apply.Stderr))
	c.Assert(schemaModeInventoryOf(c, conn), qt.Equals, before)
}
