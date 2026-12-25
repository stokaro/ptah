//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
)

// sqliteStoredDefaults reads the value of b in every row of t, as SQL.
const sqliteStoredDefaults = "SELECT quote(b) FROM t ORDER BY rowid"

// execSQLiteStatements runs statements on the SQLite database at url.
func execSQLiteStatements(c *qt.C, url string, statements ...string) {
	c.Helper()
	conn := connectDevDialect(c, url)
	for _, statement := range statements {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
}

// SQLite reads DEFAULT "new" as the string 'new'. Written back with its quotes
// inside the string, a rebuild stored two quote characters where the database
// stored none, and a database that held them compared equal to a schema that
// declared the empty string (stokaro/ptah#7733). Each row applies the schema to
// a database holding held, applies it again, inserts a row that takes the
// default, and reads b back.
func TestApplySQLiteQuotedDefaultE2E(t *testing.T) {
	tests := []struct {
		name   string
		held   []string
		schema string
		want   []string
	}{
		{
			name:   "a rebuild keeps the empty string",
			held:   []string{`CREATE TABLE t(a INT, b TEXT NOT NULL DEFAULT "")`},
			schema: `CREATE TABLE t(a TEXT, b TEXT NOT NULL DEFAULT "");`,
			want:   []string{`''`},
		},
		{
			name:   "a rebuild fills a null with the string",
			held:   []string{`CREATE TABLE t(a INT, b TEXT DEFAULT "new")`, `INSERT INTO t(a, b) VALUES (1, NULL)`},
			schema: `CREATE TABLE t(a INT, b TEXT NOT NULL DEFAULT "new");`,
			want:   []string{`'new'`, `'new'`},
		},
		{
			name:   "a new table",
			schema: `CREATE TABLE t(a INT, b TEXT DEFAULT "");`,
			want:   []string{`''`},
		},
		{
			name:   "a boolean default that stores a string is left alone",
			held:   []string{`CREATE TABLE t(a INT, b BOOLEAN DEFAULT "false")`},
			schema: `CREATE TABLE t(a INT, b BOOLEAN DEFAULT "false");`,
			want:   []string{`'false'`},
		},
		{
			name:   "a new table with a boolean default that stores a string",
			schema: `CREATE TABLE t(a INT, b BOOLEAN DEFAULT 'true');`,
			want:   []string{`'true'`},
		},
		{
			name:   "a default that stores two quotes is corrected",
			held:   []string{`CREATE TABLE t(a INT, b TEXT NOT NULL DEFAULT '""')`},
			schema: `CREATE TABLE t(a INT, b TEXT NOT NULL DEFAULT '');`,
			want:   []string{`''`},
		},
		{
			name:   "a default that stores two quotes is kept where declared",
			held:   []string{`CREATE TABLE t(a INT, b TEXT NOT NULL DEFAULT '""')`},
			schema: `CREATE TABLE t(a INT, b TEXT NOT NULL DEFAULT '""');`,
			want:   []string{`'""'`},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "t.db"))
			execSQLiteStatements(c, database, test.held...)
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(test.schema+"\n"), 0o600), qt.IsNil)
			args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

			applied := runPtahIn(c, args...)
			again := runPtahIn(c, args...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced")
			execSQLiteStatements(c, database, "INSERT INTO t(a) VALUES (2)")
			c.Assert(catalogReadBack(c, database, []string{sqliteStoredDefaults}), qt.DeepEquals, [][]string{test.want})
		})
	}
}

// The SQL inspected from a database with quoted defaults creates a database
// that stores the same values.
func TestInspectSQLiteQuotedDefaultReplaysE2E(t *testing.T) {
	c := qt.New(t)
	source := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "source.db"))
	execSQLiteStatements(c, source, `CREATE TABLE t(a INT, b TEXT DEFAULT "", d TEXT DEFAULT [x y], n INTEGER DEFAULT "1")`)
	replayed := atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "replayed.db"))

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", source, "--format", "sql")
	file := filepath.Join(c.TempDir(), "inspected.sql")
	c.Assert(os.WriteFile(file, []byte(inspected.Stdout), 0o600), qt.IsNil)
	applied := runPtahIn(c, "schema", "apply", "--db-url", replayed, "--schema-file", file, "--auto-approve")

	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	execSQLiteStatements(c, replayed, "INSERT INTO t(a) VALUES (1)")
	c.Assert(catalogReadBack(c, replayed, []string{"SELECT quote(b) || quote(d) || typeof(n) FROM t"}),
		qt.DeepEquals, [][]string{{`''` + `'x y'` + "integer"}})
}
