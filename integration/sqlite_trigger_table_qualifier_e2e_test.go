//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasurl"
)

// sqliteTriggerTableQualifiers are schemas whose trigger names its table
// qualified with main, SQLite's default schema, or with an UPDATE column list.
// held is what sqlite_schema holds for the trigger after the apply, as
// `<name>|<tbl_name>`.
//
// Measured on sqlite3 3.54.0: SQLite stores the CREATE TRIGGER text as
// written, `ON "main"."t"` included, and tbl_name t. Read from the text, the
// table was one name holding the quotes and the dot, so every later plan
// created the trigger again, before it dropped the one in place, and the apply
// failed with `trigger "g" already exists`.
var sqliteTriggerTableQualifiers = []struct {
	name   string
	schema string
	held   string
}{
	{
		name: "a trigger on main.t",
		schema: "CREATE TABLE t (a INTEGER PRIMARY KEY);\n" +
			"CREATE TRIGGER g AFTER INSERT ON main.t BEGIN SELECT 1; END;\n",
		held: "g|t",
	},
	{
		name: "a trigger on t of a table main.t",
		schema: "CREATE TABLE main.t (a INTEGER PRIMARY KEY);\n" +
			"CREATE TRIGGER g AFTER INSERT ON t BEGIN SELECT 1; END;\n",
		held: "g|t",
	},
	{
		name: "a trigger on a bracketed main.t",
		schema: "CREATE TABLE t (a INTEGER PRIMARY KEY);\n" +
			"CREATE TRIGGER g AFTER INSERT ON [main].[t] BEGIN SELECT 1; END;\n",
		held: "g|t",
	},
	{
		name: "a trigger on UPDATE OF a column list",
		schema: "CREATE TABLE t (a INTEGER PRIMARY KEY, \"B c\" INTEGER, d INTEGER);\n" +
			"CREATE TRIGGER g AFTER UPDATE OF \"B c\", d ON t BEGIN SELECT 1; END;\n",
		held: "g|t",
	},
}

// TestSQLiteTriggerTableQualifierConvergesE2E applies each schema twice and
// reads sqlite_schema back. The second apply has nothing to do.
func TestSQLiteTriggerTableQualifierConvergesE2E(t *testing.T) {
	for _, test := range sqliteTriggerTableQualifiers {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			target := atlasurl.SQLiteURLFromPath(filepath.Join(dir, "trigger.db"))
			file := filepath.Join(dir, "schema.sql")
			c.Assert(os.WriteFile(file, []byte(test.schema), 0o600), qt.IsNil)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
			again := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			c.Assert(catalogReadBack(c, target, []string{
				"SELECT name || '|' || tbl_name FROM sqlite_schema WHERE type = 'trigger'",
			}), qt.DeepEquals, [][]string{{test.held}})
		})
	}
}
