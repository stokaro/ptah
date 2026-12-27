//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// A schema comment and a foreign key both depend on an earlier declaration.
// Read the exported files through the same command that applies them.
func TestPostgresSplitSQLReadsBackE2E(t *testing.T) {
	c := qt.New(t)
	url, _ := scratchReplayDatabase(c)
	db := connectDevDialect(c, url)
	for _, statement := range []string{
		"CREATE SCHEMA app",
		"COMMENT ON SCHEMA app IS 'application'",
		"CREATE TYPE app.status AS ENUM ('ready', 'sent')",
		"COMMENT ON TYPE app.status IS 'delivery status'",
		"CREATE TABLE app.parent (id int PRIMARY KEY, state app.status)",
		"CREATE TABLE app.child (id int PRIMARY KEY, parent_id int, CONSTRAINT fk_parent FOREIGN KEY (parent_id) REFERENCES app.parent (id))",
		"CREATE INDEX child_parent ON app.child (parent_id)",
	} {
		_, err := db.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	for _, test := range []struct{ mode, entry string }{
		{"object", "main.sql"},
		{"schema", ""},
		{"type", ""},
	} {
		t.Run(test.mode, func(t *testing.T) {
			c := qt.New(t)
			out := filepath.Join(c.TempDir(), "out")
			inspection := runPtahIn(c, "schema", "inspect", "--db-url", url, "--format", "sql", "--out-dir", out, "--split", test.mode)
			c.Assert(inspection.ExitCode, qt.Equals, 0, historyComment(inspection))

			plan := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", filepath.Join(out, test.entry), "--dry-run")

			c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
			c.Assert(plan.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(plan))
		})
	}
}

// A rollback must keep values written to the plain column. PostgreSQL
// refuses SET EXPRESSION on that column, so the file names the manual step.
func TestPostgresDroppedExpressionRollbackE2E(t *testing.T) {
	c := qt.New(t)
	url, _ := scratchReplayDatabase(c)
	db := connectDevDialect(c, url)
	_, err := db.ExecContext(c.Context(), "CREATE TABLE t (a int, c int GENERATED ALWAYS AS (a + 1) STORED)")
	c.Assert(err, qt.IsNil)
	file := writeDeclaredSchemaFile(c, "schema.sql", "CREATE TABLE t (a int, c int, added int);")
	dir := c.TempDir()
	generated := runPtahIn(c, "migrations", "generate", "--db-url", url, "--schema-file", file, "--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
	c.Assert(generated.Stderr, qt.Contains, "restore the generation expression of", historyComment(generated))
	files, err := filepath.Glob(filepath.Join(dir, "*.down.sql"))
	c.Assert(err, qt.IsNil)
	c.Assert(files, qt.HasLen, 1)
	body, err := os.ReadFile(files[0])
	c.Assert(err, qt.IsNil)
	c.Assert(string(body), qt.Contains, "restore the generation expression of")
	c.Assert(string(body), qt.Not(qt.Contains), "SET EXPRESSION")
	up := runPtahIn(c, "migrations", "up", "--db-url", url, "--migrations-dir", dir)
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	_, err = db.ExecContext(c.Context(), "INSERT INTO t (a, c) VALUES (10, 42)")
	c.Assert(err, qt.IsNil)

	down := runPtahIn(c, "migrations", "down", "--db-url", url, "--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
	c.Assert(heldColumns(c, url, "SELECT c::text FROM t WHERE a = 10"), qt.Equals, "42")
	c.Assert(emptyRollbackCount(c, url, "SELECT count(*) FROM pg_attribute WHERE attrelid = 't'::regclass AND attname = 'added' AND NOT attisdropped"), qt.Equals, 0)
}
