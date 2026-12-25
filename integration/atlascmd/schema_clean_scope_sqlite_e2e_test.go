//go:build integration

package atlas_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
)

// With foreign keys on, SQLite deletes the rows of a table before it drops it,
// and the ON DELETE actions of the tables that reference it run. A narrowed
// `schema clean` promises to leave the tables it keeps alone, so it drops with
// foreign keys off, and refuses a selection that would leave a kept table with
// a reference to nothing.

// scopedCleanSQLite creates a database with statements and returns its path
// and address.
func scopedCleanSQLite(c *qt.C, statements string) (path, url string) {
	c.Helper()
	path = filepath.Join(c.TempDir(), "app.db")
	db, err := sql.Open("sqlite", path)
	c.Assert(err, qt.IsNil)
	_, err = db.ExecContext(c.Context(), statements)
	c.Assert(err, qt.IsNil)
	c.Assert(db.Close(), qt.IsNil)
	return path, atlasurl.SQLiteURLFromPath(path)
}

// scopedCleanSQLiteValue reads one text value back from the database.
func scopedCleanSQLiteValue(c *qt.C, path, query string) string {
	c.Helper()
	db, err := sql.Open("sqlite", path)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	var value sql.NullString
	c.Assert(db.QueryRowContext(c.Context(), query).Scan(&value), qt.IsNil)
	return value.String
}

const (
	scopedCleanSQLiteTables = "SELECT group_concat(name, ',') FROM (SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name)"
	scopedCleanSQLiteSchema = `CREATE TABLE users (id INTEGER PRIMARY KEY);
CREATE TABLE orders (id INTEGER PRIMARY KEY, uid INTEGER REFERENCES users(id) ON DELETE CASCADE);
CREATE TABLE audit (id INTEGER PRIMARY KEY, uid INTEGER REFERENCES users(id) ON DELETE SET NULL);
CREATE TABLE free (id INTEGER PRIMARY KEY);
INSERT INTO users VALUES (1), (2);
INSERT INTO orders VALUES (1, 1), (2, 1);
INSERT INTO audit VALUES (1, 1);
INSERT INTO free VALUES (1);`
)

// TestSchemaCleanScopeSQLite_FailurePathE2E refuses a selection that drops a
// table two kept tables reference, before it drops anything, and refuses the
// dry run of it too.
func TestSchemaCleanScopeSQLite_FailurePathE2E(t *testing.T) {
	compat := buildSchemaInspectBinary(qt.New(t), "ptah-compat", "ptah.run/cmd/ptah-compat")
	tests := []struct {
		name string
		args []string
	}{
		{name: "excluded", args: []string{"--exclude", "orders", "--exclude", "audit", "--auto-approve"}},
		{name: "not included", args: []string{"--include", "users", "--auto-approve"}},
		{name: "dry run", args: []string{"--include", "users", "--dry-run"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path, url := scopedCleanSQLite(c, scopedCleanSQLiteSchema)

			_, stderr, code := runAtlasBinary(compat, nil, append([]string{"schema", "clean", "--url", url}, test.args...)...)

			c.Assert(code, qt.Equals, 1)
			c.Assert(stderr, qt.Contains, `table "audit", which the plan keeps, references "users"; table "orders", which the plan keeps, references "users"`)
			c.Assert(scopedCleanSQLiteValue(c, path, scopedCleanSQLiteTables), qt.Equals, "audit,free,orders,users")
			c.Assert(scopedCleanSQLiteValue(c, path, "SELECT count(*) FROM orders WHERE uid = 1"), qt.Equals, "2")
			c.Assert(scopedCleanSQLiteValue(c, path, "SELECT count(*) FROM audit WHERE uid = 1"), qt.Equals, "1")
		})
	}
}

// TestSchemaCleanScopeSQLite_HappyPathE2E drops the selected tables whatever
// their names, a parent before the child that references it included, and
// leaves the rows of the others. Strict mode runs the same plan for a cleanup
// without a selector.
func TestSchemaCleanScopeSQLite_HappyPathE2E(t *testing.T) {
	compat := buildSchemaInspectBinary(qt.New(t), "ptah-compat", "ptah.run/cmd/ptah-compat")
	const parentFirst = `CREATE TABLE a_parent (id INTEGER PRIMARY KEY);
CREATE TABLE z_child (id INTEGER PRIMARY KEY, pid INTEGER NOT NULL REFERENCES a_parent(id));
INSERT INTO a_parent VALUES (1);
INSERT INTO z_child VALUES (1, 1);`
	tests := []struct {
		name       string
		schema     string
		env        []string
		args       []string
		wantTables string
	}{
		{name: "a child is dropped and its parent stays", schema: scopedCleanSQLiteSchema, args: []string{"--include", "orders"}, wantTables: "audit,free,users"},
		{name: "a parent goes with every child", schema: scopedCleanSQLiteSchema, args: []string{"--exclude", "free"}, wantTables: "free"},
		{name: "the parent sorts first", schema: parentFirst + "CREATE TABLE free (id INTEGER PRIMARY KEY); INSERT INTO free VALUES (1);", args: []string{"--exclude", "free"}, wantTables: "free"},
		{name: "strict mode without a selector", schema: parentFirst, env: []string{"PTAH_ATLAS_STRICT_COMPAT=1"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			path, url := scopedCleanSQLite(c, test.schema)

			stdout, stderr, code := runAtlasBinary(compat, test.env,
				append([]string{"schema", "clean", "--url", url, "--auto-approve"}, test.args...)...)

			c.Assert(code, qt.Equals, 0, qt.Commentf("stdout=%q stderr=%q", stdout, stderr))
			c.Assert(scopedCleanSQLiteValue(c, path, scopedCleanSQLiteTables), qt.Equals, test.wantTables)
			c.Assert(scopedCleanSQLiteValue(c, path, "SELECT count(*) FROM pragma_foreign_key_check"), qt.Equals, "0")
		})
	}
}
