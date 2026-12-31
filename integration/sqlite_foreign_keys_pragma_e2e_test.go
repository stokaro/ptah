//go:build integration

package integration_test

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
)

// SQLite ignores PRAGMA foreign_keys inside a transaction and reports success.
// A migration that rebuilds a referenced table then runs with foreign keys on,
// and its DROP TABLE deletes the rows of every table that references the
// rebuilt one with ON DELETE CASCADE. The migrator suspends enforcement on the
// connection instead, wherever the pragma stands in the file and however it is
// spelled. Every test here reads the referencing rows back.

const sqlitePragmaInit = `CREATE TABLE parent (id INTEGER PRIMARY KEY, a TEXT);
CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE);
INSERT INTO parent VALUES (1, 'x'), (2, 'y');
INSERT INTO child VALUES (1, 1), (2, 2);
`

const sqlitePragmaRebuild = `CREATE TABLE new_parent (id INTEGER PRIMARY KEY, a TEXT NOT NULL);
INSERT INTO new_parent (id, a) SELECT id, a FROM parent;
DROP TABLE parent;
ALTER TABLE new_parent RENAME TO parent;
`

// sqlitePragmaFiles are migration files that hold the rebuild.
var sqlitePragmaFiles = []struct {
	name string
	body string
}{
	{name: "as the planner writes it", body: "PRAGMA foreign_keys = off;\n" + sqlitePragmaRebuild + "PRAGMA foreign_keys = on;\n"},
	{name: "a backfill ahead of the pair", body: "UPDATE parent SET a = '' WHERE a IS NULL;\nPRAGMA foreign_keys = off;\n" + sqlitePragmaRebuild + "PRAGMA foreign_keys = on;\n"},
	{name: "a statement behind the pair", body: "PRAGMA foreign_keys = off;\n" + sqlitePragmaRebuild + "PRAGMA foreign_keys = on;\nUPDATE child SET parent_id = 2 WHERE id = 1;\n"},
	{name: "a pair that is never closed", body: "PRAGMA foreign_keys = off;\n" + sqlitePragmaRebuild},
	{name: "a call with a schema and quotes", body: "PRAGMA\tmain.\"foreign_keys\"('off');\n" + sqlitePragmaRebuild + "PRAGMA foreign_keys(yes);\n"},
	{name: "a comment inside the pragma", body: "PRAGMA /* keep the children */ foreign_keys = 0;\n" + sqlitePragmaRebuild + "PRAGMA foreign_keys = 1;\n"},
}

// sqlitePragmaSurfaces apply a directory in the Atlas layout: args take the
// directory, the database address and the transaction mode.
var sqlitePragmaSurfaces = []struct {
	name   string
	target clirun.Target
	args   func(dir, url, mode string) []string
}{
	{name: "ptah", target: clirun.Ptah, args: func(dir, url, mode string) []string {
		return []string{"migrations", "up", "--migrations-dir", dir, "--dir-format", "atlas", "--db-url", url, "--tx-mode", mode}
	}},
	{name: "ptah-compat", target: clirun.Compat, args: func(dir, url, mode string) []string {
		return []string{"migrate", "apply", "--dir", "file://" + filepath.ToSlash(dir), "--url", url, "--tx-mode", mode}
	}},
}

// TestSQLiteMigrationKeepsReferencingRows_HappyPathE2E applies each file on
// both binaries, with one transaction per file and one for the run.
func TestSQLiteMigrationKeepsReferencingRows_HappyPathE2E(t *testing.T) {
	for _, surface := range sqlitePragmaSurfaces {
		for _, file := range sqlitePragmaFiles {
			for _, mode := range []string{"file", "all"} {
				t.Run(surface.name+"/"+file.name+"/"+mode, func(t *testing.T) {
					c := qt.New(t)
					root := c.TempDir()
					dir := writeSQLitePragmaMigrations(c, root, file.body)
					path := filepath.Join(root, "app.db")

					run := runSQLitePragmaSurface(c, surface.target, root, surface.args(dir, atlasurl.SQLiteURLFromPath(path), mode))

					c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
					db := openSQLitePragmaDatabase(c, path)
					c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM child"), qt.Equals, 2)
					c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM pragma_table_info('parent') WHERE name = 'a' AND \"notnull\" = 1"), qt.Equals, 1)
					c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM pragma_foreign_key_check"), qt.Equals, 0)
				})
			}
		}
	}
}

// sqlitePragmaRefused are files that change a parent row outside the pair,
// where SQLite would take the child rows along or refuse the statement.
// Foreign keys are off for the whole transaction, so no action runs.
var sqlitePragmaRefused = []struct {
	name string
	body string
}{
	{name: "a deleted parent ahead of the pair", body: "DELETE FROM parent WHERE id = 1;\n" + sqlitePragmaFiles[0].body},
	{name: "a deleted parent behind the pair", body: sqlitePragmaFiles[0].body + "DELETE FROM parent WHERE id = 1;\n"},
	// Every child has a parent again at the end, and it is the wrong one.
	{name: "keys that move by one", body: "UPDATE parent SET id = id - 1;\n" + sqlitePragmaFiles[0].body},
	{name: "two parents that exchange their keys", body: "UPDATE parent SET id = 100 WHERE id = 1;\nUPDATE parent SET id = 1 WHERE id = 2;\n" +
		"UPDATE parent SET id = 2 WHERE id = 100;\n" + sqlitePragmaFiles[0].body},
	// The trigger runs behind the action in SQLite, which leaves it nothing.
	{name: "a trigger that moves the child rows away", body: "CREATE TRIGGER away AFTER DELETE ON parent BEGIN\n" +
		"  UPDATE child SET parent_id = 2 WHERE parent_id = OLD.id;\nEND;\nDELETE FROM parent WHERE id = 1;\n" + sqlitePragmaFiles[0].body},
	// Two files that are joined keep the mark of the second one.
	{name: "a byte order mark ahead of the statement", body: "CREATE TABLE extra (id INTEGER);\n\ufeffUPDATE parent SET id = id - 1;\n" +
		sqlitePragmaFiles[0].body},
	{name: "a parent that replaces another one", body: "UPDATE OR REPLACE parent SET id = 1 WHERE id = 2;\n" + sqlitePragmaFiles[0].body},
}

// TestSQLiteMigrationKeepsReferencingRows_FailurePathE2E refuses each file at
// the statement that leaves a child row behind, and keeps every row.
func TestSQLiteMigrationKeepsReferencingRows_FailurePathE2E(t *testing.T) {
	for _, surface := range sqlitePragmaSurfaces {
		for _, file := range sqlitePragmaRefused {
			for _, mode := range []string{"file", "all"} {
				t.Run(surface.name+"/"+file.name+"/"+mode, func(t *testing.T) {
					c := qt.New(t)
					root := c.TempDir()
					dir := filepath.Join(root, "migrations")
					path := filepath.Join(root, "app.db")
					args := surface.args(dir, atlasurl.SQLiteURLFromPath(path), mode)
					addSQLitePragmaMigration(c, root, "20260101000001_init.sql", sqlitePragmaInit)
					seeded := runSQLitePragmaSurface(c, surface.target, root, args)
					c.Assert(seeded.ExitCode, qt.Equals, 0, qt.Commentf("%s", seeded.Stderr))
					addSQLitePragmaMigration(c, root, "20260101000002_rebuild.sql", file.body)

					run := runSQLitePragmaSurface(c, surface.target, root, args)

					c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
					db := openSQLitePragmaDatabase(c, path)
					c.Assert(run.Stderr, qt.Contains, "row(s) of child reference parent")
					c.Assert(run.Stderr, qt.Contains, "run the statement in a transaction without the pragma")
					c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM parent"), qt.Equals, 2)
					c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM child WHERE parent_id = id"), qt.Equals, 2)
				})
			}
		}
	}
}

// TestSQLiteMigrationPragmaEndsWithItsFileE2E runs a file that turns foreign
// keys off and never on again, and a file behind it that deletes a parent, in
// one transaction. The pragma covers its own file only, so the second file is
// refused as one ahead of the pragma is.
func TestSQLiteMigrationPragmaEndsWithItsFileE2E(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	path := filepath.Join(root, "app.db")
	dir := writeSQLitePragmaMigrations(c, root, "PRAGMA foreign_keys = off;\n"+sqlitePragmaRebuild)
	addSQLitePragmaMigration(c, root, "20260101000003_delete.sql", "UPDATE parent SET id = 100 WHERE id = 1;\n"+
		"UPDATE parent SET id = 1 WHERE id = 2;\nUPDATE parent SET id = 2 WHERE id = 100;\n")

	run := runSQLitePragmaSurface(c, clirun.Ptah, root, sqlitePragmaSurfaces[0].args(dir, atlasurl.SQLiteURLFromPath(path), "all"))

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(run.Stderr, qt.Contains, "SQL: UPDATE parent SET id = 100 WHERE id = 1")
}

// sqlitePragmaDesired makes parent.a mandatory, which SQLite can only do by
// rebuilding the table.
const sqlitePragmaDesired = `CREATE TABLE parent (id INTEGER PRIMARY KEY, a TEXT NOT NULL);
CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id) ON DELETE CASCADE);
`

// applyEditedSQLitePlan applies [sqlitePragmaDesired] to a seeded database with
// an editor that puts statement ahead of the generated plan.
func applyEditedSQLitePlan(c *qt.C, statement string) (clirun.Result, *sql.DB) {
	c.Helper()
	root := c.TempDir()
	db := openSQLitePragmaDatabase(c, filepath.Join(root, "app.db"))
	_, err := db.ExecContext(c.Context(), sqlitePragmaInit)
	c.Assert(err, qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "schema.sql"), []byte(sqlitePragmaDesired), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(root, "ahead.sql"), []byte(statement+"\n"), 0o600), qt.IsNil)
	editor := filepath.Join(root, "ahead.sh")
	script := fmt.Sprintf("#!/bin/sh\ncat %q \"$1\" > \"$1.new\" && mv \"$1.new\" \"$1\"\n", filepath.Join(root, "ahead.sql"))
	c.Assert(os.WriteFile(editor, []byte(script), 0o700), qt.IsNil) // #nosec G306 -- the editor must be executable
	env := append(clirun.WithoutPtahVariables(os.Environ()), "VISUAL="+editor, "PTAH_ALLOW_NONINTERACTIVE_EDIT=1")

	run := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: root, Env: env}, "schema", "apply",
		"--db-url", atlasurl.SQLiteURLFromPath(filepath.Join(root, "app.db")), "--schema-file", "schema.sql", "--edit", "--auto-approve")
	return run, db
}

// TestSQLiteEditedPlanKeepsReferencingRows_HappyPathE2E puts a backfill ahead
// of the pragma pair the plan starts with. The pragma is then in the middle of
// the plan, and the rebuild still keeps the child rows.
func TestSQLiteEditedPlanKeepsReferencingRows_HappyPathE2E(t *testing.T) {
	c := qt.New(t)

	run, db := applyEditedSQLitePlan(c, "UPDATE parent SET a = 'edited' WHERE id = 1;")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM parent WHERE a = 'edited'"), qt.Equals, 1)
	c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM pragma_table_info('parent') WHERE name = 'a' AND \"notnull\" = 1"), qt.Equals, 1)
	c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM child WHERE parent_id = id"), qt.Equals, 2)
}

// TestSQLiteEditedPlanKeepsReferencingRows_FailurePathE2E puts a statement
// there that leaves a child row without its parent.
func TestSQLiteEditedPlanKeepsReferencingRows_FailurePathE2E(t *testing.T) {
	c := qt.New(t)

	run, db := applyEditedSQLitePlan(c, "DELETE FROM parent WHERE id = 1;")

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(run.Stderr, qt.Contains, "1 row(s) of child reference parent")
	c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM parent"), qt.Equals, 2)
	c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM child WHERE parent_id = id"), qt.Equals, 2)
}

// TestSQLiteSchemaTransactionKeepsReferencingRowsLive runs the rebuild through
// the public transaction, as an embedder that executes a generated plan does.
func TestSQLiteSchemaTransactionKeepsReferencingRowsLive(t *testing.T) {
	c := qt.New(t)
	path := filepath.Join(c.TempDir(), "app.db")
	conn, err := dbschema.ConnectToDatabase(c.Context(), atlasurl.SQLiteURLFromPath(path))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	_, err = conn.ExecContext(c.Context(), sqlitePragmaInit)
	c.Assert(err, qt.IsNil)
	tx, err := conn.SchemaWriter().BeginTransaction(c.Context())
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = tx.Rollback() })

	for _, statement := range []string{
		"PRAGMA foreign_keys = off", "CREATE TABLE new_parent (id INTEGER PRIMARY KEY, a TEXT NOT NULL)",
		"INSERT INTO new_parent (id, a) SELECT id, a FROM parent", "DROP TABLE parent",
		"ALTER TABLE new_parent RENAME TO parent", "PRAGMA foreign_keys = on",
	} {
		c.Assert(tx.ExecuteSQL(c.Context(), statement), qt.IsNil)
	}
	c.Assert(tx.Commit(), qt.IsNil)

	var children int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM child").Scan(&children), qt.IsNil)
	c.Assert(children, qt.Equals, 2)
}

// writeSQLitePragmaMigrations writes the migration that creates and fills the
// tables and one with body, and hashes the directory.
func writeSQLitePragmaMigrations(c *qt.C, root, body string) string {
	c.Helper()
	addSQLitePragmaMigration(c, root, "20260101000001_init.sql", sqlitePragmaInit)
	addSQLitePragmaMigration(c, root, "20260101000002_rebuild.sql", body)
	return filepath.Join(root, "migrations")
}

// addSQLitePragmaMigration writes one migration under root and hashes the
// directory again.
func addSQLitePragmaMigration(c *qt.C, root, name, body string) {
	c.Helper()
	dir := filepath.Join(root, "migrations")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	hashed := runSQLitePragmaSurface(c, clirun.Compat, root, []string{"migrate", "hash", "--dir", "file://" + filepath.ToSlash(dir)})
	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("%s", hashed.Stderr))
}

func runSQLitePragmaSurface(c *qt.C, target clirun.Target, dir string, args []string) clirun.Result {
	c.Helper()
	return clirun.Run(c, target, clirun.Options{Dir: dir, Env: clirun.WithoutPtahVariables(os.Environ())}, args...)
}

func openSQLitePragmaDatabase(c *qt.C, path string) *sql.DB {
	c.Helper()
	db, err := sql.Open("sqlite", path)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	return db
}
