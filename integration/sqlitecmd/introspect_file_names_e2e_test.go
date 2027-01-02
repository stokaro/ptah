//go:build integration

package sqlitecmd_test

import (
	"bytes"
	"database/sql"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	_ "modernc.org/sqlite" // reads the rows the apply left, without Ptah in between

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/root"
)

// The models `ptah introspect` writes declare every table of the database they
// were read from, whatever the table is called. A table whose name ends in
// _test, or in an operating system or an architecture, would be written to a
// file that Ptah or the Go toolchain skips, and a schema apply from the models
// would drop the table with its rows. Only the rows left in the database say
// that it did not.
func TestIntrospectedModelsKeepTablesNamedLikeSkippedFiles(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	models := filepath.Join(dir, "models")
	seedSQLite(c, dbPath, `
CREATE TABLE load_test (id INTEGER PRIMARY KEY, note TEXT);
CREATE TABLE load_test2 (id INTEGER PRIMARY KEY, note TEXT);
CREATE TABLE build_linux (id INTEGER PRIMARY KEY, note TEXT);
CREATE TABLE x_windows_amd64 (id INTEGER PRIMARY KEY, note TEXT);`)
	seedSQLite(c, dbPath, `
INSERT INTO load_test (id, note) VALUES (1, 'load_test');
INSERT INTO load_test2 (id, note) VALUES (1, 'load_test2');
INSERT INTO build_linux (id, note) VALUES (1, 'build_linux');
INSERT INTO x_windows_amd64 (id, note) VALUES (1, 'x_windows_amd64');`)
	url := atlasurl.SQLiteURLFromPath(dbPath)
	runNative(c, "introspect", "--db-url", url, "--output", models, "--package", "models")

	runNative(c, "schema", "apply", "--db-url", url, "--root-dir", models, "--auto-approve")

	c.Assert(notesOf(c, dbPath), qt.DeepEquals, []string{"build_linux", "load_test", "load_test2", "x_windows_amd64"})
}

// runNative runs the native command tree, requires it to succeed and returns
// its output.
func runNative(c *qt.C, args ...string) string {
	c.Helper()
	cmd := root.NewRootCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	cmd.SetArgs(args)
	c.Assert(cmd.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%v:\n%s", args, out.String()))
	return out.String()
}

// notesOf returns the note every table of the fixture holds, in order.
func notesOf(c *qt.C, dbPath string) []string {
	c.Helper()
	db, err := sql.Open("sqlite", dbPath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	rows, err := db.QueryContext(c.Context(), `
SELECT note FROM build_linux UNION ALL SELECT note FROM load_test
UNION ALL SELECT note FROM load_test2 UNION ALL SELECT note FROM x_windows_amd64 ORDER BY note`)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var notes []string
	for rows.Next() {
		var note string
		c.Assert(rows.Scan(&note), qt.IsNil)
		notes = append(notes, note)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return notes
}
