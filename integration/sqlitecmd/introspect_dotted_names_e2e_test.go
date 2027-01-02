//go:build integration

package sqlitecmd_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
)

// SQLite holds a table called x_linux.v2 as one name. A model that writes the
// name bare declares a table v2 in a schema x_linux, and the next apply drops
// the real table with its rows. The tables foo_a and foo.a derive one Go name,
// which Ptah refuses in its own output. Only the rows left in the database say
// that nothing was dropped.
func TestIntrospectedModelsKeepTablesWithADotInTheirNames(t *testing.T) {
	c := qt.New(t)
	dir := c.TempDir()
	dbPath := filepath.Join(dir, "app.db")
	models := filepath.Join(dir, "models")
	seedSQLite(c, dbPath, `
CREATE TABLE "x_linux.v2" (id INTEGER PRIMARY KEY, "a.b" INTEGER);
CREATE INDEX "i.x" ON "x_linux.v2" ("a.b");
CREATE TABLE "a.b.c" (id INTEGER PRIMARY KEY);
CREATE TABLE foo_a (id INTEGER PRIMARY KEY);
CREATE TABLE "foo.a" (id INTEGER PRIMARY KEY, x INTEGER REFERENCES "x_linux.v2" (id));
CREATE VIEW "v.x" AS SELECT id FROM "x_linux.v2";
CREATE TRIGGER "t.x" AFTER INSERT ON "x_linux.v2" BEGIN UPDATE "x_linux.v2" SET "a.b" = 7 WHERE id = NEW.id; END;`)
	seedSQLite(c, dbPath, `
INSERT INTO "x_linux.v2" (id) VALUES (1), (2);
INSERT INTO "a.b.c" (id) VALUES (3);
INSERT INTO foo_a (id) VALUES (4);
INSERT INTO "foo.a" (id, x) VALUES (5, 1);`)
	url := atlasurl.SQLiteURLFromPath(dbPath)
	runNative(c, "introspect", "--db-url", url, "--output", models, "--package", "models")

	applied := runNative(c, "schema", "apply", "--db-url", url, "--root-dir", models, "--auto-approve")

	c.Assert(applied, qt.Contains, "Schema is synced, no changes to be made")
	c.Assert(numbersOf(c, dbPath, `SELECT id FROM "x_linux.v2" UNION ALL SELECT id FROM "a.b.c"
UNION ALL SELECT id FROM foo_a UNION ALL SELECT id FROM "foo.a" ORDER BY 1`), qt.DeepEquals, []int{1, 2, 3, 4, 5})
	c.Assert(numbersOf(c, dbPath, `SELECT "a.b" FROM "x_linux.v2" JOIN "v.x" USING (id) ORDER BY id`), qt.DeepEquals, []int{7, 7})
}

// numbersOf returns the one column of numbers a query reads.
func numbersOf(c *qt.C, dbPath, query string) []int {
	c.Helper()
	db, err := sql.Open("sqlite", dbPath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	rows, err := db.QueryContext(c.Context(), query)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var numbers []int
	for rows.Next() {
		var number int
		c.Assert(rows.Scan(&number), qt.IsNil)
		numbers = append(numbers, number)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return numbers
}
