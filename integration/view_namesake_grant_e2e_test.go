//go:build integration

package integration_test

import (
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

			applied := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()}, args...)
			held := readScopeValue(c, database, written.Replace(viewNamesakeReadBack))
			again := clirun.Run(c, binary.program, clirun.Options{Dir: c.TempDir()}, args...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(held, qt.Equals, "public.mv SELECT, public.v SELECT, tv ON public.v, public.mv_id")
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made")
		})
	}
}
