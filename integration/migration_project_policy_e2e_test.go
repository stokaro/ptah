//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
)

func migrationProject(c *qt.C, config, desired string) (dbURL, configPath, schemaPath string) {
	c.Helper()
	dir := c.TempDir()
	url := atlasurl.SQLiteURLFromPath(filepath.Join(dir, "target.db"))
	cfg := filepath.Join(dir, "ptah.yaml")
	schema := filepath.Join(dir, "schema.sql")
	c.Assert(os.WriteFile(cfg, []byte(config), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(schema, []byte(desired), 0o600), qt.IsNil)
	return url, cfg, schema
}

func TestMigrationPreviewProjectTimeout(t *testing.T) {
	for _, args := range [][]string{
		{"migrations", "plan"}, {"schema", "compare"}, {"schema", "drift"},
	} {
		t.Run(args[1], func(t *testing.T) {
			c := qt.New(t)
			url, cfg, schema := migrationProject(c, "migration: {connect_timeout: soon}", "CREATE TABLE t(id integer PRIMARY KEY);")
			result := runPtahIn(c, append(args, "--config", cfg, "--db-url", url, "--schema-file", schema)...)
			c.Assert(result.Stderr, qt.Contains, `invalid --connect-timeout value "soon"`, historyComment(result))
		})
	}
}
func TestMigrationPreviewSavedPlanTimeout(t *testing.T) {
	c := qt.New(t)
	url, cfg, schema := migrationProject(c, "migration: {connect_timeout: soon}", "CREATE TABLE t(id integer PRIMARY KEY);")
	plan := filepath.Join(c.TempDir(), "reviewed.json")
	saved := runPtahIn(c, "schema", "plan", "--db-url", url, "--schema-file", schema, "--output", plan)
	c.Assert(saved.ExitCode, qt.Equals, 0, historyComment(saved))
	result := runPtahIn(c, "schema", "apply", "--plan", plan, "--dry-run", "--db-url", url, "--config", cfg)
	c.Assert(result.Stderr, qt.Contains, `invalid --connect-timeout value "soon"`, historyComment(result))
}

func TestMigrationPreviewUsesDiffPolicy(t *testing.T) {
	c := qt.New(t)
	url, cfg, schema := migrationProject(c, "diff: {skip: [drop_table], concurrent_index: true, concurrent_index_drop: true}", "CREATE TABLE items(id integer PRIMARY KEY);")
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), "CREATE TABLE legacy(id integer PRIMARY KEY)")
	c.Assert(err, qt.IsNil)
	args := []string{"--config", cfg, "--db-url", url, "--schema-file", schema, "--check-destructive"}
	preview := runPtahIn(c, append([]string{"migrations", "plan"}, args...)...)
	c.Assert(preview.ExitCode, qt.Equals, 0, historyComment(preview))
	c.Assert(preview.Stdout, qt.Contains, "-- SKIP: DROP TABLE")
	dir := c.TempDir()
	gen := runPtahIn(c, append([]string{"migrations", "generate", "--migrations-dir", dir, "--name", "items"}, args...)...)
	c.Assert(gen.ExitCode, qt.Equals, 0, historyComment(gen))
	up, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(up, qt.HasLen, 1)
	data, err := os.ReadFile(up[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(data), qt.Contains, "-- SKIP: DROP TABLE")
}

func TestMigrationPreviewShadowRepeatables(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	target, _, schema := migrationProject(c, "", "CREATE TABLE users(id INTEGER PRIMARY KEY); CREATE TABLE posts(id INTEGER PRIMARY KEY, extra text); CREATE VIEW v AS SELECT id FROM users;")
	shadow := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "shadow.db"))
	for name, sql := range map[string]string{
		"0000000001_a.up.sql":   "CREATE TABLE users (id INTEGER PRIMARY KEY);",
		"0000000001_a.down.sql": "DROP TABLE users;",
		"0000000002_b.up.sql":   "CREATE TABLE posts (id INTEGER PRIMARY KEY);",
		"0000000002_b.down.sql": "DROP TABLE posts;",
		"R__v.sql":              "CREATE VIEW v AS SELECT id FROM users;",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(sql), 0o600), qt.IsNil)
	}
	base := []string{"--db-url", target, "--migrations-dir", dir, "--migrations-table", "ops_revisions"}
	up := runPtahIn(c, append([]string{"migrations", "up"}, base...)...)
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	conn, err := dbschema.ConnectToDatabase(c.Context(), target)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	_, err = conn.ExecContext(c.Context(), "DELETE FROM ops_revisions")
	c.Assert(err, qt.IsNil)
	check := append(base, "--shadow-db", shadow)
	baseline := runPtahIn(c, append([]string{"migrations", "baseline", "--version", "2"}, check...)...)
	c.Assert(baseline.ExitCode, qt.Equals, 0, historyComment(baseline))
	gen := runPtahIn(c, append([]string{"migrations", "generate", "--schema-file", schema, "--name", "extra"}, check...)...)
	c.Assert(gen.ExitCode, qt.Equals, 0, historyComment(gen))
	for _, statement := range []string{"DROP VIEW v", "DELETE FROM ops_revisions_repeatable"} {
		_, err = conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil)
	}
	down := runPtahIn(c, append([]string{"migrations", "down", "--target", "1", "--confirm"}, check...)...)
	c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
}

func TestMigrationReplayRunnerPostgres(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	target := newEmptyReadScopeDatabase(c, "runner")
	shadow := newEmptyReadScopeDatabase(c, "replay")
	cfg := filepath.Join(c.TempDir(), "ptah.yaml")
	c.Assert(os.WriteFile(cfg, []byte("migration: {runner: golang-migrate}"), 0o600), qt.IsNil)
	for name, sql := range map[string]string{
		"0000000001_a.up.sql":   "BEGIN; CREATE TABLE items (id INTEGER PRIMARY KEY); COMMIT;",
		"0000000001_a.down.sql": "DROP TABLE items;",
		"0000000002_b.up.sql":   "CREATE INDEX CONCURRENTLY items_id ON items(id);",
		"0000000002_b.down.sql": "DROP INDEX items_id;",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(sql), 0o600), qt.IsNil)
	}
	for _, args := range [][]string{
		{"up", "--db-url", target, "--config", cfg},
		{"drift", "--db-url", target, "--config", cfg, "--shadow-db", shadow},
		{"up", "--db-url", target, "--config", cfg, "--check-drift", "--shadow-db", shadow},
		{"checkpoint", "--dry-run", "--config", cfg, "--shadow-db", shadow},
	} {
		result := runPtahIn(c, append(append([]string{"migrations"}, args...), "--migrations-dir", dir)...)
		c.Assert(result.ExitCode, qt.Equals, 0, historyComment(result))
	}
	execPostgresFamilySQL(c, c.Context(), target, "DELETE FROM schema_migrations")
	baseline := runPtahIn(c, "migrations", "baseline", "--db-url", target, "--runner", "golang-migrate", "--migrations-dir", dir, "--version", "2", "--shadow-db", shadow)
	c.Assert(baseline.ExitCode, qt.Equals, 0, historyComment(baseline))
}
