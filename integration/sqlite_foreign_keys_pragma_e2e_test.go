//go:build integration

package integration_test

import (
	"database/sql"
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

// TestSQLiteMigrationKeepsReferencingRows_FailurePathE2E deletes a parent in
// the file that rebuilds it. Foreign keys are off for the whole transaction,
// so no row of child follows the parent; the check before the commit refuses
// the file and names the table.
func TestSQLiteMigrationKeepsReferencingRows_FailurePathE2E(t *testing.T) {
	c := qt.New(t)
	root := c.TempDir()
	dir := writeSQLitePragmaMigrations(c, root, "DELETE FROM parent WHERE id = 1;\n"+sqlitePragmaFiles[0].body)
	surface := sqlitePragmaSurfaces[0]
	path := filepath.Join(root, "app.db")

	run := runSQLitePragmaSurface(c, surface.target, root, surface.args(dir, atlasurl.SQLiteURLFromPath(path), "file"))

	c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(run.Stderr, qt.Contains, "1 row(s) of child violate the foreign key to parent")
	db := openSQLitePragmaDatabase(c, path)
	c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM parent"), qt.Equals, 2)
	c.Assert(readSQLiteCount(c, db, "SELECT count(*) FROM child"), qt.Equals, 2)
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
	dir := filepath.Join(root, "migrations")
	c.Assert(os.Mkdir(dir, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000001_init.sql"), []byte(sqlitePragmaInit), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000002_rebuild.sql"), []byte(body), 0o600), qt.IsNil)
	hashed := runSQLitePragmaSurface(c, clirun.Compat, root, []string{"migrate", "hash", "--dir", "file://" + filepath.ToSlash(dir)})
	c.Assert(hashed.ExitCode, qt.Equals, 0, qt.Commentf("%s", hashed.Stderr))
	return dir
}

func runSQLitePragmaSurface(c *qt.C, target clirun.Target, dir string, args []string) clirun.Result {
	c.Helper()
	return clirun.Run(c, target, clirun.Options{Dir: dir, Env: environmentWithoutPtahVariables()}, args...)
}

func openSQLitePragmaDatabase(c *qt.C, path string) *sql.DB {
	c.Helper()
	db, err := sql.Open("sqlite", path)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	return db
}
