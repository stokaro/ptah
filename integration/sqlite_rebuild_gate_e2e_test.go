//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

const sqliteGateRebuild = `CREATE TABLE copy_items(id INTEGER PRIMARY KEY, label TEXT);
INSERT INTO copy_items (id, label) SELECT id, label FROM items;
DROP TABLE items;
ALTER TABLE copy_items RENAME TO items;
`

func writeSQLiteGateMigration(c *qt.C, dir, file, up string) {
	c.Helper()
	c.Assert(os.WriteFile(filepath.Join(dir, file+".up.sql"), []byte(up), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, file+".down.sql"), []byte("-- No rollback operations needed\n"), 0o600), qt.IsNil)
}

func TestSQLiteRebuildGatePreservesLiveColumnsE2E(t *testing.T) {
	c := qt.New(t)
	target := newSQLiteCarryFixture(c, "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, memo TEXT);\n"+
		"INSERT INTO items VALUES (1, 'kept', 'precious');", "")
	dir := t.TempDir()
	writeSQLiteGateMigration(c, dir, "0000000001_rebuild", sqliteGateRebuild)

	out := runPtahIn(c, "migrations", "up", "--migrations-dir", dir, "--db-url", target.url)

	c.Assert(out.ExitCode, qt.Equals, 2, qt.Commentf("%s", out.Stderr))
	c.Assert(out.Stderr, qt.Contains, "destructive/drop-table")
	var memo string
	c.Assert(target.db.QueryRowContext(c.Context(), "SELECT memo FROM items WHERE id = 1").Scan(&memo), qt.IsNil)
	c.Assert(memo, qt.Equals, "precious")
}

func TestSQLiteRebuildGateReadsEarlierPendingColumnsE2E(t *testing.T) {
	c := qt.New(t)
	target := newSQLiteCarryFixture(c, "CREATE TABLE unrelated (id INTEGER PRIMARY KEY);", "")
	dir := t.TempDir()
	writeSQLiteGateMigration(c, dir, "0000000001_create", "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, memo TEXT);\n")
	writeSQLiteGateMigration(c, dir, "0000000002_rebuild", sqliteGateRebuild)

	out := runPtahIn(c, "migrations", "up", "--migrations-dir", dir, "--db-url", target.url)

	c.Assert(out.ExitCode, qt.Equals, 2, qt.Commentf("%s", out.Stderr))
	c.Assert(out.Stderr, qt.Contains, "0000000002_rebuild.up.sql:3 destructive/drop-table")
	var tables int
	c.Assert(target.db.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM sqlite_schema WHERE name = 'items'").Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, 0)
}

func TestSQLiteRebuildGateAllowsCompleteCopyE2E(t *testing.T) {
	c := qt.New(t)
	target := newSQLiteCarryFixture(c, "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT);\n"+
		"INSERT INTO items VALUES (1, 'kept');", "")
	dir := t.TempDir()
	writeSQLiteGateMigration(c, dir, "0000000001_rebuild", sqliteGateRebuild)

	out := runPtahIn(c, "migrations", "up", "--migrations-dir", dir, "--db-url", target.url)

	c.Assert(out.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", out.Stdout, out.Stderr))
	var label string
	c.Assert(target.db.QueryRowContext(c.Context(), "SELECT label FROM items WHERE id = 1").Scan(&label), qt.IsNil)
	c.Assert(label, qt.Equals, "kept")
}

func TestSQLiteRebuildGateRejectsTemporaryCopyE2E(t *testing.T) {
	c := qt.New(t)
	target := newSQLiteCarryFixture(c, "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT);\n"+
		"INSERT INTO items VALUES (1, 'kept');", "")
	dir := t.TempDir()
	copySQL := strings.Replace(sqliteGateRebuild, "CREATE TABLE", "CREATE TEMPORARY TABLE", 1)
	writeSQLiteGateMigration(c, dir, "0000000001_rebuild", copySQL)

	out := runPtahIn(c, "migrations", "up", "--migrations-dir", dir, "--db-url", target.url)

	c.Assert(out.ExitCode, qt.Equals, 2, qt.Commentf("%s", out.Stderr))
	c.Assert(out.Stderr, qt.Contains, "destructive/drop-table")
	var label string
	c.Assert(target.db.QueryRowContext(c.Context(), "SELECT label FROM items WHERE id = 1").Scan(&label), qt.IsNil)
	c.Assert(label, qt.Equals, "kept")
}

func TestSQLiteRebuildGatePreservesDistinctNonASCIIColumnsE2E(t *testing.T) {
	c := qt.New(t)
	target := newSQLiteCarryFixture(c, `CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, "é" TEXT, "É" TEXT);
INSERT INTO items VALUES (1, 'kept', 'lower', 'upper');`, "")
	dir := t.TempDir()
	copySQL := `CREATE TABLE copy_items(id INTEGER PRIMARY KEY, label TEXT, "é" TEXT);
INSERT INTO copy_items (id, label, "é") SELECT id, label, "é" FROM items;
DROP TABLE items;
ALTER TABLE copy_items RENAME TO items;
`
	writeSQLiteGateMigration(c, dir, "0000000001_rebuild", copySQL)

	out := runPtahIn(c, "migrations", "up", "--migrations-dir", dir, "--db-url", target.url)

	c.Assert(out.ExitCode, qt.Equals, 2, qt.Commentf("%s", out.Stderr))
	c.Assert(out.Stderr, qt.Contains, "drops data from columns É")
	var value string
	c.Assert(target.db.QueryRowContext(c.Context(), `SELECT "É" FROM items WHERE id = 1`).Scan(&value), qt.IsNil)
	c.Assert(value, qt.Equals, "upper")
}

func TestSQLiteRebuildGateRefusesUnknownColumnSetE2E(t *testing.T) {
	c := qt.New(t)
	target := newSQLiteCarryFixture(c, "CREATE TABLE unrelated (id INTEGER PRIMARY KEY);", "")
	dir := t.TempDir()
	writeSQLiteGateMigration(c, dir, "0000000001_create", `CREATE TABLE items AS SELECT 1 AS precious;
ALTER TABLE items ADD COLUMN label TEXT;`)
	writeSQLiteGateMigration(c, dir, "0000000002_rebuild", `CREATE TABLE copy_items(label TEXT);
INSERT INTO copy_items (label) SELECT label FROM items;
DROP TABLE items;
ALTER TABLE copy_items RENAME TO items;
`)

	out := runPtahIn(c, "migrations", "up", "--migrations-dir", dir, "--db-url", target.url)

	c.Assert(out.ExitCode, qt.Equals, 2, qt.Commentf("%s", out.Stderr))
	c.Assert(out.Stderr, qt.Contains, "cannot verify that rebuilding table items preserves every column")
	var tables int
	c.Assert(target.db.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM sqlite_schema WHERE name = 'items'").Scan(&tables), qt.IsNil)
	c.Assert(tables, qt.Equals, 0)
}

func TestSQLiteRebuildGateGeneratedColumnE2E(t *testing.T) {
	for _, tc := range []struct {
		name, decl  string
		exit, value int
	}{
		{"generated", "GENERATED ALWAYS AS (id*2) VIRTUAL", 0, 3},
		{"client", "DEFAULT 10", 2, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			target := newSQLiteCarryFixture(c, "CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER "+tc.decl+"); INSERT INTO items(id) VALUES(1);", "")
			dir := t.TempDir()
			writeSQLiteGateMigration(c, dir, "0000000001_change", "ALTER TABLE items DROP COLUMN n; ALTER TABLE items ADD COLUMN n INTEGER GENERATED ALWAYS AS (id*3) VIRTUAL;")
			out := runPtahIn(c, "migrations", "up", "--migrations-dir", dir, "--db-url", target.url)
			c.Assert(out.ExitCode, qt.Equals, tc.exit, qt.Commentf("%s", out.Stderr))
			var n int
			c.Assert(target.db.QueryRowContext(c.Context(), "SELECT n FROM items WHERE id=1").Scan(&n), qt.IsNil)
			c.Assert(n, qt.Equals, tc.value)
		})
	}
}

func TestSQLiteRebuildRatingE2E(t *testing.T) {
	for _, tc := range []struct {
		name, extra string
		exit        int
		want        string
	}{{"complete", ", label TEXT", 0, "copies every row and column"}, {"lost", "", 2, "omits existing columns: label"}} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			target := newSQLiteCarryFixture(c, "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT);", "")
			schema := filepath.Join(t.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte("CREATE TABLE items(id INTEGER PRIMARY KEY"+tc.extra+", CONSTRAINT k CHECK (id>0));"), 0o600), qt.IsNil)
			plan := runPtahIn(c, "migrations", "plan", "--db-url", target.url, "--schema-file", schema, "--report", "json")
			c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("%s", plan.Stderr))
			c.Assert(plan.Stdout, qt.Contains, tc.want)
			generated := runPtahIn(c, "migrations", "generate", "--db-url", target.url, "--schema-file", schema, "--name", "check", "--migrations-dir", t.TempDir(), "--check-destructive")
			c.Assert(generated.ExitCode, qt.Equals, tc.exit, qt.Commentf("%s", generated.Stderr))
		})
	}
}
