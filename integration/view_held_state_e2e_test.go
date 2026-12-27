//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// heldStateTarget is a scratch PostgreSQL database and three roles no schema
// file names: {ro}, which default privileges give every future table to,
// {low}, which owns objects and may read nothing else, and {app}, which holds
// privileges.
type heldStateTarget struct {
	url   string
	db    *sql.DB
	dir   string
	names *strings.Replacer
}

func newHeldStateTarget(c *qt.C, fixture string) heldStateTarget {
	c.Helper()
	role := scratchRole(dbtarget.PostgreSQL)
	ro, low, app := role(c), role(c), role(c)
	target := heldStateTarget{names: strings.NewReplacer("{ro}", ro, "{low}", low, "{app}", app), dir: c.TempDir()}
	target.url = postgresScratchDevURL(c, "ptah_held_state")
	db, err := sql.Open("pgx", target.url)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	target.db = db
	_, err = db.ExecContext(c.Context(), target.names.Replace("CREATE ROLE {ro}; CREATE ROLE {low}; CREATE ROLE {app};\n"+fixture))
	c.Assert(err, qt.IsNil)
	return target
}

// schemaFile writes schema as the target's desired schema.
func (t heldStateTarget) schemaFile(c *qt.C, schema string) string {
	c.Helper()
	path := filepath.Join(t.dir, "schema.sql")
	c.Assert(os.WriteFile(path, []byte(schema), 0o600), qt.IsNil)
	return path
}

// ptah runs the native binary in the target's directory and requires success.
func (t heldStateTarget) ptah(c *qt.C, args ...string) string {
	c.Helper()
	got := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: t.dir}, args...)
	c.Assert(got.ExitCode, qt.Equals, 0, qt.Commentf("%v\nstdout:\n%s\nstderr:\n%s", args, got.Stdout, got.Stderr))
	return got.Stdout
}

// upAndDown generates the migration to schema, applies it and rolls it back. It
// returns the text of every down file.
func (t heldStateTarget) upAndDown(c *qt.C, schema string, extra ...string) (down string) {
	c.Helper()
	migrations := filepath.Join(t.dir, "migrations")
	t.ptah(c, append([]string{"migrations", "generate", "--db-url", t.url, "--migrations-dir", migrations, "--schema-file", t.schemaFile(c, schema), "--name", "change"}, extra...)...)
	t.ptah(c, "migrations", "up", "--db-url", t.url, "--migrations-dir", migrations, "--allow-destructive")
	t.ptah(c, "migrations", "down", "--db-url", t.url, "--migrations-dir", migrations, "--target", "0", "--confirm")
	files, err := filepath.Glob(filepath.Join(migrations, "*.down.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.Not(qt.HasLen), 0)
	var written strings.Builder
	for _, file := range files {
		text, err := os.ReadFile(file)
		c.Assert(err, qt.IsNil)
		written.Write(text)
	}
	return written.String()
}

// state reads back what the public schema holds beside definitions: owners
// and privileges of relations and routines, column defaults and comments of
// views, and the indexes, triggers, rules and statistics on them.
func (t heldStateTarget) state(c *qt.C) []string {
	c.Helper()
	return queryStrings(c, t.db, `
SELECT 'relation ' || c.relname || ' ' || pg_get_userbyid(c.relowner) || ' ' ||
       COALESCE((SELECT string_agg(a::text, ',' ORDER BY a::text) FROM unnest(c.relacl) a), '')
FROM pg_class c WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('v', 'm', 'S') AND c.relname NOT LIKE 'schema\_migrations%'
UNION ALL
SELECT 'routine ' || p.oid::regprocedure || ' ' || pg_get_userbyid(p.proowner) || ' ' ||
       COALESCE((SELECT string_agg(a::text, ',' ORDER BY a::text) FROM unnest(p.proacl) a), '')
FROM pg_proc p WHERE p.pronamespace = 'public'::regnamespace
UNION ALL
SELECT 'column ' || a.attrelid::regclass || '.' || a.attname || ' ' || COALESCE(pg_get_expr(d.adbin, d.adrelid), '') || ' ' ||
       COALESCE(col_description(a.attrelid, a.attnum), '') || ' ' || COALESCE(a.attacl::text, '')
FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('v', 'm') AND a.attnum > 0
UNION ALL
SELECT 'index ' || pg_get_indexdef(i.indexrelid) || ' ' || COALESCE(obj_description(i.indexrelid, 'pg_class'), '')
FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'm'
UNION ALL
SELECT 'trigger ' || pg_get_triggerdef(t.oid) || ' ' || COALESCE(obj_description(t.oid, 'pg_trigger'), '') FROM pg_trigger t WHERE NOT t.tgisinternal
UNION ALL
SELECT 'rule ' || pg_get_ruledef(r.oid) || ' ' || COALESCE(obj_description(r.oid, 'pg_rewrite'), '')
FROM pg_rewrite r JOIN pg_class c ON c.oid = r.ev_class WHERE c.relnamespace = 'public'::regnamespace AND r.rulename <> '_RETURN'
UNION ALL
SELECT 'statistics ' || pg_get_statisticsobjdef(s.oid) || ' ' || COALESCE(obj_description(s.oid, 'pg_statistic_ext'), '') FROM pg_statistic_ext s
ORDER BY 1`)
}

const (
	// heldStateTables is what the change and the schema share, with the type
	// of notes.title as %s.
	heldStateTables = "CREATE TABLE notes (id bigint PRIMARY KEY, title varchar(%s), n integer);\nCREATE TABLE erased (what text);\n"
	// heldStateViews is the objects over notes that a schema file declares.
	heldStateViews = `CREATE VIEW titles AS SELECT id, title FROM notes;
CREATE MATERIALIZED VIEW counts AS SELECT id, title, n FROM notes;
CREATE FUNCTION title_of(t titles, q text) RETURNS text LANGUAGE plpgsql SECURITY DEFINER AS $$ DECLARE r text; BEGIN EXECUTE q INTO r; RETURN r; END $$;
CREATE PROCEDURE touch(t titles) LANGUAGE sql SECURITY DEFINER AS $$ SELECT 1 $$;
CREATE SEQUENCE ticket;
`
	heldStateFunction = "CREATE FUNCTION titles_ins() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;\n"
	// heldStateDefaults are in force when the objects are created, so each
	// REVOKE below takes back what they gave.
	heldStateDefaults = `ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT ON TABLES TO {ro} WITH GRANT OPTION;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT EXECUTE ON FUNCTIONS TO {ro};
ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
`
	// heldStateHeld is what no schema file states about those objects.
	heldStateHeld = `REVOKE ALL ON titles FROM {ro};
GRANT SELECT ON titles TO {ro};
GRANT SELECT (title) ON titles TO {app};
GRANT UPDATE ON titles TO {app} WITH GRANT OPTION;
REVOKE ALL ON counts FROM {ro};
GRANT USAGE ON SEQUENCE ticket TO {app};
ALTER VIEW titles ALTER COLUMN title SET DEFAULT 'none';
COMMENT ON COLUMN titles.title IS 'the note''s title';
COMMENT ON COLUMN counts.n IS 'how many';
CREATE RULE titles_erase AS ON DELETE TO titles DO INSTEAD INSERT INTO erased VALUES ('row');
COMMENT ON RULE titles_erase ON titles IS 'log it';
CREATE TRIGGER titles_ins INSTEAD OF INSERT ON titles FOR EACH ROW EXECUTE FUNCTION titles_ins();
COMMENT ON TRIGGER titles_ins ON titles IS 'kept';
CREATE UNIQUE INDEX counts_id ON counts (id);
COMMENT ON INDEX counts_id IS 'for a concurrent refresh';
CREATE STATISTICS counts_stats ON id, n FROM counts;
GRANT EXECUTE ON FUNCTION title_of(titles, text) TO PUBLIC;
REVOKE EXECUTE ON FUNCTION title_of(titles, text) FROM {ro};
REVOKE EXECUTE ON PROCEDURE touch(titles) FROM {ro};
ALTER VIEW titles OWNER TO {low};
ALTER FUNCTION title_of(titles, text) OWNER TO {low};
ALTER PROCEDURE touch(titles) OWNER TO {low};
`
)

func heldStateSchema(width string) string {
	return strings.ReplaceAll(heldStateTables, "%s", width)
}

// TestSchemaApplyRebuildKeepsWhatAViewHeldE2E widens a column under a view and
// a materialized view and applies it with the shipped binary. The rebuild drops
// both, with the routines that take the view's rows, and the database holds
// afterwards exactly what it held before: a role whose access was revoked does
// not get it back through default privileges, a SECURITY DEFINER routine still
// runs as the role that owned it, and the index and trigger a selector keeps,
// the column defaults and comments, the rule and the statistics are still
// there. A role, a grant or a default privilege a selector leaves out of the
// comparison is kept the same way.
func TestSchemaApplyRebuildKeepsWhatAViewHeldE2E(t *testing.T) {
	kept := []string{"--exclude", "public.titles.titles_ins", "--exclude", "public.counts.counts_id"}
	for _, test := range []struct {
		name  string
		extra []string
	}{
		{name: "an index and a trigger a selector keeps", extra: kept},
		{name: "roles left out", extra: append([]string{"--exclude", "*[type=role]"}, kept...)},
		{name: "grants left out", extra: append([]string{"--exclude", "*[type=grant]"}, kept...)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := newHeldStateTarget(c, heldStateSchema("10")+heldStateDefaults+heldStateViews+heldStateFunction+heldStateHeld)
			before := target.state(c)
			schema := target.schemaFile(c, heldStateSchema("20")+heldStateViews+heldStateFunction)
			apply := append([]string{"schema", "apply", "--db-url", target.url, "--schema-file", schema, "--auto-approve"}, test.extra...)

			planned := target.ptah(c, apply...)

			c.Assert(planned, qt.Contains, `DROP VIEW "public"."titles";`)
			c.Assert(target.state(c), qt.DeepEquals, before, qt.Commentf("%s", planned))
			c.Assert(target.ptah(c, apply...), qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// TestSchemaApplyRebuildKeepsASkippedIndexE2E keeps an undeclared unique index
// with the skip policy instead of a selector. The plan says the index is not
// dropped, so the rebuilt materialized view has it, and a concurrent refresh,
// which needs it, still runs.
func TestSchemaApplyRebuildKeepsASkippedIndexE2E(t *testing.T) {
	c := qt.New(t)
	target := newHeldStateTarget(c, heldStateSchema("10")+heldStateViews+"CREATE UNIQUE INDEX counts_id ON counts (id);\n")
	config := filepath.Join(target.dir, "ptah.yaml")
	c.Assert(os.WriteFile(config, []byte("diff:\n  skip: [drop_index]\n"), 0o600), qt.IsNil)
	before := target.state(c)

	planned := target.ptah(c, "schema", "apply", "--config", config, "--db-url", target.url, "--auto-approve",
		"--schema-file", target.schemaFile(c, heldStateSchema("20")+heldStateViews))

	c.Assert(planned, qt.Contains, "SKIP: DROP INDEX")
	c.Assert(target.state(c), qt.DeepEquals, before, qt.Commentf("%s", planned))
	_, err := target.db.ExecContext(c.Context(), "REFRESH MATERIALIZED VIEW CONCURRENTLY counts")
	c.Assert(err, qt.IsNil)
}

// TestSchemaApplyRebuildKeepsWhoADefinerRoutineRunsAsE2E calls a SECURITY
// DEFINER routine that runs a query it is given, before and after a rebuild
// drops it with the view its argument names. Its owner may read nothing, so
// the caller is refused both times. Owned by the role that applies the plan,
// the routine would read the table for anyone.
func TestSchemaApplyRebuildKeepsWhoADefinerRoutineRunsAsE2E(t *testing.T) {
	c := qt.New(t)
	target := newHeldStateTarget(c, heldStateSchema("10")+heldStateViews+"ALTER FUNCTION title_of(titles, text) OWNER TO {low};\n")
	call := func() error {
		var value sql.NullString
		return target.db.QueryRowContext(c.Context(), "SELECT title_of(NULL::titles, 'SELECT count(*) FROM erased')").Scan(&value)
	}
	c.Assert(call(), qt.ErrorMatches, `(?s).*permission denied for table erased.*`)

	target.ptah(c, "schema", "apply", "--db-url", target.url, "--auto-approve",
		"--schema-file", target.schemaFile(c, heldStateSchema("20")+heldStateViews))

	c.Assert(call(), qt.ErrorMatches, `(?s).*permission denied for table erased.*`)
}

// The role gets EXECUTE on every new function. A change of input type creates
// a new function, so removing the old grant must take effect on that one too.
func TestSchemaApplyRemovesDefaultGrantOnRetypedRoutineE2E(t *testing.T) {
	c := qt.New(t)
	target := newHeldStateTarget(c, `
		ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
		ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT EXECUTE ON FUNCTIONS TO {ro};
		CREATE FUNCTION g(a integer) RETURNS text LANGUAGE sql AS $$SELECT a::text$$;
	`)
	role := target.names.Replace("{ro}")
	schema := target.schemaFile(c, "CREATE ROLE "+role+";\nCREATE FUNCTION g(a bigint) RETURNS text LANGUAGE sql AS $$SELECT a::text$$;\n")
	apply := []string{"schema", "apply", "--db-url", target.url, "--schema-file", schema, "--auto-approve"}
	const canExecute = "SELECT has_function_privilege($1::name, $2::text, 'EXECUTE')"
	var allowed bool
	c.Assert(target.db.QueryRowContext(c.Context(), canExecute, role, "g(integer)").Scan(&allowed), qt.IsNil)
	c.Assert(allowed, qt.IsTrue)

	planned := target.ptah(c, apply...)

	c.Assert(target.db.QueryRowContext(c.Context(), canExecute, role, "g(bigint)").Scan(&allowed), qt.IsNil)
	c.Assert(allowed, qt.IsFalse, qt.Commentf("%s", planned))
	c.Assert(target.ptah(c, apply...), qt.Contains, "Schema is synced, no changes to be made.")
}

// TestMigrationsDownReturnsWhatTheUpTookE2E applies a generated migration and
// rolls it back, and reads the same state before and after: for a column type
// change that rebuilds the views, and for the removal of the views, the
// routines and the sequence, whose rollback creates each again.
func TestMigrationsDownReturnsWhatTheUpTookE2E(t *testing.T) {
	for _, test := range []struct {
		name, schema string
		extra        []string
	}{
		{name: "a rebuild", schema: heldStateSchema("20") + heldStateViews + heldStateFunction,
			extra: []string{"--exclude", "titles.titles_ins", "--exclude", "counts.counts_id"}},
		{name: "a removal", schema: heldStateSchema("10") + heldStateFunction},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := newHeldStateTarget(c, heldStateSchema("10")+heldStateDefaults+heldStateViews+heldStateFunction+heldStateHeld)
			before := target.state(c)

			down := target.upAndDown(c, test.schema, test.extra...)

			c.Assert(target.state(c), qt.DeepEquals, before, qt.Commentf("%s", down))
		})
	}
}
