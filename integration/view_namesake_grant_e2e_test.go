//go:build integration

package integration_test

import (
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// viewNamesakes is a view, a materialized view and a table of another schema
// by the name of each, and what is granted on and attached to the two views.
// The file names each view without its schema, as PostgreSQL resolves it.
const (
	viewNamesakes = `CREATE SCHEMA other;
CREATE TABLE users (id int PRIMARY KEY);
CREATE TABLE other.v (id int PRIMARY KEY);
CREATE TABLE other.mv (id int PRIMARY KEY);
CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE VIEW v AS SELECT id FROM users;
CREATE MATERIALIZED VIEW mv AS SELECT id FROM users;
`
	viewNamesakeChildren = `GRANT SELECT ON v TO {role};
GRANT SELECT ON mv TO {role};
CREATE TRIGGER tv INSTEAD OF INSERT ON v FOR EACH ROW EXECUTE FUNCTION f();
CREATE UNIQUE INDEX mv_id ON mv (id);
`
	viewNamesakeReadBack = `SELECT concat_ws(', ',
(SELECT string_agg(n.nspname || '.' || c.relname || ' ' || a.privilege_type, ', ' ORDER BY n.nspname, c.relname)
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(c.relacl) a JOIN pg_roles r ON r.oid = a.grantee
  WHERE r.rolname = '{role}'),
(SELECT string_agg(tgname || ' ON ' || n.nspname || '.' || c.relname, ', ')
  FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE NOT tgisinternal),
(SELECT string_agg(schemaname || '.' || indexname, ', ') FROM pg_indexes WHERE indexname = 'mv_id'))`
)

// TestSchemaApplyGrantsOnTheViewItNamesE2E applies rights on the view v and
// the materialized view mv beside a table of each name in the schema other.
// Bound to the only table of the name, the grant gives the role the rows of
// other.v, and the view stays closed.
func TestSchemaApplyGrantsOnTheViewItNamesE2E(t *testing.T) {
	for _, binary := range respelledPrograms {
		t.Run(binary.name, func(t *testing.T) {
			c := qt.New(t)
			role := includeChildRole(c)
			written := strings.NewReplacer("{role}", role)
			database, dev := declaredSchemaTarget(c, dbtarget.PostgreSQL), declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declaredSchemaExec(c, database, viewNamesakes)
			file := writeDeclaredSchemaFile(c, "schema.sql", viewNamesakes+written.Replace(viewNamesakeChildren))
			args := append(binary.args(database, dev, file), binary.schemas, "public,other")

			applied := clirun.Run(c, binary.program, trustedReplay(c), args...)
			held := readScopeValue(c, database, written.Replace(viewNamesakeReadBack))
			again := clirun.Run(c, binary.program, trustedReplay(c), args...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(held, qt.Equals, "public.mv SELECT, public.v SELECT, tv ON public.v, public.mv_id")
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made")
		})
	}
}

// namesakeElsewhere is the table app.items beside a view of that name in the
// schema rep, and a bare grant and a bare trigger. A session on public finds
// neither relation, so the table is the only one either can mean.
const (
	namesakeElsewhere = `CREATE SCHEMA app;
CREATE SCHEMA rep;
CREATE TABLE app.items (id int PRIMARY KEY);
CREATE VIEW rep.items AS SELECT 1 AS id;
CREATE FUNCTION app.f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
GRANT SELECT ON items TO {role};
CREATE TRIGGER tr BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION app.f();
`
	namesakeElsewhereModels = `package models

//ptah:schema:table name="items" schema="app"
type Item struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int
}

//ptah:schema:view name="rep.items" body="SELECT 1 AS id"
type ItemsView struct{}

//ptah:schema:grant role="{role}" privileges="SELECT" on_table="items"
//ptah:schema:trigger name="tr" table="items" timing="BEFORE" event="INSERT" for="ROW" body="BEGIN RETURN NEW; END"
type Rights struct{}
`
)

// TestSchemaApplyGrantsOnTheTableBesideAViewOfAnotherSchemaE2E applies the
// grant and the trigger from a file and from Go models, and applies them again.
// Read as the view's, the two name no object of the target: the Go models fail
// on `relation "items" does not exist`, and the file plans the trigger of
// app.items for a drop on every run after the first.
func TestSchemaApplyGrantsOnTheTableBesideAViewOfAnotherSchemaE2E(t *testing.T) {
	sources := []struct {
		name, file, body string
		args             func(declared string) []string
	}{
		{name: "a file", file: "schema.sql", body: namesakeElsewhere,
			args: func(declared string) []string { return []string{"--schema-file", declared} }},
		{name: "a file, two schemas named", file: "schema.sql", body: namesakeElsewhere,
			args: func(declared string) []string { return []string{"--schema-file", declared, "--schemas", "app,rep"} }},
		{name: "Go models", file: "models.go", body: namesakeElsewhereModels,
			args: func(declared string) []string { return []string{"--root-dir", filepath.Dir(declared)} }},
	}
	for _, source := range sources {
		t.Run(source.name, func(t *testing.T) {
			c := qt.New(t)
			role := includeChildRole(c)
			written := strings.NewReplacer("{role}", role)
			database := declaredSchemaTarget(c, dbtarget.PostgreSQL)
			declared := writeDeclaredSchemaFile(c, source.file, written.Replace(source.body))
			args := append([]string{"schema", "apply", "--db-url", database, "--auto-approve"}, source.args(declared)...)

			applied := clirun.Run(c, clirun.Ptah, trustedReplay(c), args...)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			again := clirun.Run(c, clirun.Ptah, trustedReplay(c), args...)

			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made")
			c.Assert(readScopeValue(c, database, written.Replace(viewNamesakeReadBack)), qt.Equals, "app.items SELECT, tr ON app.items")
		})
	}
}

// TestSchemaApplyGrantsOnTheViewTheServerFindsE2E grants on V beside the view v
// and a table other.V. SQL Server compares names without case under its default
// collation, so V is the view, and rights on the table give the role its rows.
func TestSchemaApplyGrantsOnTheViewTheServerFindsE2E(t *testing.T) {
	c := qt.New(t)
	target, db := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, db, "CREATE ROLE rdr")
	declared := writeDeclaredSchemaFile(c, "schema.sql", `CREATE SCHEMA other;
GO
CREATE TABLE other.V (id int);
GO
CREATE VIEW v AS SELECT id FROM other.V;
GO
GRANT SELECT ON V TO rdr;
GO
`)
	args := []string{"schema", "apply", "--db-url", target, "--schema-file", declared, "--auto-approve"}

	applied := clirun.Run(c, clirun.Ptah, trustedReplay(c), args...)
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	var held string
	c.Assert(db.QueryRowContext(c.Context(), `SELECT STRING_AGG(OBJECT_SCHEMA_NAME(major_id) + '.' + OBJECT_NAME(major_id), ' ')
		FROM sys.database_permissions WHERE class = 1 AND grantee_principal_id = USER_ID('rdr')`).Scan(&held), qt.IsNil)
	c.Assert(held, qt.Equals, "dbo.v")

	again := clirun.Run(c, clirun.Ptah, trustedReplay(c), args...)
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made")
}
