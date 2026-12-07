//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSQLiteTriggerEventChangeE2E applies a schema whose trigger fires on
// UPDATE OF email, then the schema with the trigger firing on UPDATE and a new
// column, and reads sqlite_schema back. The second apply drops the trigger and
// creates it again with the declared event, and a third apply has nothing to
// do.
func TestSQLiteTriggerEventChangeE2E(t *testing.T) {
	c := qt.New(t)
	target := sqliteScratchURL(c)
	before := writeTriggerNamespaceSchema(c, "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);\n"+
		"CREATE TRIGGER trg_users_email AFTER UPDATE OF email ON users FOR EACH ROW BEGIN SELECT NEW.email; END;\n")
	after := writeTriggerNamespaceSchema(c, "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL, name TEXT);\n"+
		"CREATE TRIGGER trg_users_email AFTER UPDATE ON users FOR EACH ROW BEGIN SELECT NEW.email; END;\n")

	first := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", before, "--auto-approve")
	changed := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", after, "--auto-approve")
	again := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", after, "--auto-approve")

	c.Assert(first.ExitCode, qt.Equals, 0, historyComment(first))
	c.Assert(changed.ExitCode, qt.Equals, 0, historyComment(changed))
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT sql FROM sqlite_schema WHERE type = 'trigger'",
		"SELECT name FROM pragma_table_info('users')",
	}), qt.DeepEquals, [][]string{
		{`CREATE TRIGGER "trg_users_email" AFTER UPDATE ON "users" FOR EACH ROW BEGIN SELECT NEW.email; END`},
		{"email", "id", "name"},
	})
}
