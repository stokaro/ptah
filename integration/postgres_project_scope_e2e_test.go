//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

const searchPathViews = `CREATE TABLE public.users (id integer PRIMARY KEY, active boolean, a integer, b integer);
CREATE TABLE public.orders (id integer PRIMARY KEY, user_id integer);
CREATE SCHEMA app;
SET search_path TO app;
CREATE TABLE users (id integer PRIMARY KEY, active boolean, a integer, b integer);
CREATE TABLE orders (id integer PRIMARY KEY, user_id integer);
CREATE VIEW grouped_join AS SELECT u.id FROM (users u JOIN orders o ON o.user_id = u.id);
CREATE VIEW table_query AS TABLE users;
CREATE VIEW cte_shadow AS WITH users AS (SELECT * FROM users WHERE active) SELECT id FROM users;
CREATE VIEW only_source AS SELECT id FROM ONLY users;
CREATE VIEW distinct_filter AS SELECT id FROM users WHERE a IS DISTINCT FROM b;
CREATE VIEW lateral_source AS SELECT u.id, g FROM users u CROSS JOIN LATERAL generate_series(1, u.a) AS g;
CREATE VIEW rows_from_source AS SELECT r.a FROM ROWS FROM (generate_series(1,3)) AS r(a);
CREATE VIEW materialized_cte AS WITH x AS MATERIALIZED (SELECT id FROM users) SELECT id FROM x;
`

func TestPostgresViewSearchPathRelationFormsE2E(t *testing.T) {
	c := qt.New(t)
	target := postgresScratchDevURL(c, "ptah_p1_view_path")
	reference := postgresScratchDevURL(c, "ptah_p1_view_reference")
	driftCheckRun{}.exec(c, reference, searchPathViews)
	schema := filepath.Join(t.TempDir(), "views.sql")
	c.Assert(os.WriteFile(schema, []byte(searchPathViews), 0o600), qt.IsNil)
	args := []string{"schema", "apply", "--db-url", target, "--schema-file", schema, "--schemas", "app,public", "--auto-approve"}

	first := runPtahIn(c, args...)
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", first.Stdout, first.Stderr))
	c.Check(searchPathViewDefinitions(c, target), qt.DeepEquals, searchPathViewDefinitions(c, reference))

	second := runPtahIn(c, args...)
	c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", second.Stdout, second.Stderr))
	c.Check(second.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

func searchPathViewDefinitions(c *qt.C, address string) map[string]string {
	c.Helper()
	db, err := sql.Open("pgx", address)
	c.Assert(err, qt.IsNil)
	defer db.Close()
	rows, err := db.QueryContext(c.Context(), `SELECT viewname, definition FROM pg_views WHERE schemaname = 'app'`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	definitions := make(map[string]string)
	for rows.Next() {
		var name, definition string
		c.Assert(rows.Scan(&name, &definition), qt.IsNil)
		definitions[name] = definition
	}
	c.Assert(rows.Err(), qt.IsNil)
	c.Assert(definitions, qt.HasLen, 8)
	return definitions
}

func TestSchemaDiffAndInspectHonorProjectSchemasE2E(t *testing.T) {
	c := qt.New(t)
	database := newReadScopeDatabase(c)
	dir := t.TempDir()
	conf := filepath.Join(dir, "project.yaml")
	schema := filepath.Join(dir, "desired.sql")
	c.Assert(os.WriteFile(conf, []byte("schemas: [public]\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(schema, []byte("CREATE TABLE public.a (id integer PRIMARY KEY);\n"), 0o600), qt.IsNil)

	diff := runPtahIn(c, "schema", "diff", "--from", database, "--to", schema, "--config", conf)
	inspect := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql", "--config", conf)
	wide := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql", "--config", conf, "--schemas", "extra")

	c.Assert(diff.ExitCode, qt.Equals, 0, qt.Commentf("%s", diff.Stderr))
	c.Check(diff.Stdout, qt.Not(qt.Contains), "DROP")
	c.Assert(inspect.ExitCode, qt.Equals, 0, qt.Commentf("%s", inspect.Stderr))
	c.Check(inspect.Stdout, qt.Contains, `"a"`)
	c.Check(inspect.Stdout, qt.Not(qt.Contains), `"extra"`)
	c.Check(inspect.Stdout, qt.Not(qt.Contains), `"reporting"`)
	c.Assert(wide.ExitCode, qt.Equals, 0, qt.Commentf("%s", wide.Stderr))
	c.Check(wide.Stdout, qt.Contains, `"c"`)
	c.Check(wide.Stdout, qt.Not(qt.Contains), `"a"`)
}

func TestMigrationDriftReadsAdditionalPostgresSchemasE2E(t *testing.T) {
	c := qt.New(t)
	target := postgresScratchDevURL(c, "ptah_p1_drift_target")
	shadow := postgresScratchDevURL(c, "ptah_p1_drift_shadow")
	dir := t.TempDir()
	first := filepath.Join(dir, "1_init.up.sql")
	c.Assert(os.WriteFile(first, []byte(`CREATE SCHEMA reporting;
CREATE TABLE reporting.items (id integer PRIMARY KEY, label text);
`), 0o600), qt.IsNil)
	result := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)
	c.Assert(result.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", result.Stdout, result.Stderr))

	clean := runPtahIn(c, "migrations", "drift", "--db-url", target, "--migrations-dir", dir, "--shadow-db", shadow)
	c.Assert(clean.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", clean.Stdout, clean.Stderr))
	driftCheckRun{}.exec(c, target, "ALTER TABLE reporting.items DROP COLUMN label")
	c.Assert(os.WriteFile(filepath.Join(dir, "2_pending.up.sql"), []byte("CREATE TABLE pending (id integer);"), 0o600), qt.IsNil)

	drift := runPtahIn(c, "migrations", "drift", "--db-url", target, "--migrations-dir", dir, "--shadow-db", shadow)
	apply := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--shadow-db", shadow, "--check-drift")

	c.Check(drift.ExitCode, qt.Equals, 1, qt.Commentf("%s\n%s", drift.Stdout, drift.Stderr))
	c.Check(drift.Stdout, qt.Contains, "reporting.items")
	c.Check(apply.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("%s\n%s", apply.Stdout, apply.Stderr))
	c.Check(driftCheckRun{}.scalar(c, target, "SELECT count(*) FROM pg_tables WHERE tablename = 'pending'"), qt.Equals, 0)
}
