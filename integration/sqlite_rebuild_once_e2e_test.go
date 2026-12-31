//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyRebuildsASQLiteTableOnce_HappyPathE2E changes a column and
// drops a constraint of a table whose live name differs from the declared one
// in letter case alone. SQLite holds one table, so the plan copies its rows
// once, and the rows survive.
func TestSchemaApplyRebuildsASQLiteTableOnce_HappyPathE2E(t *testing.T) {
	for _, live := range []string{"users", "Users"} {
		t.Run(live, func(t *testing.T) {
			c := qt.New(t)
			root := c.TempDir()
			db, url := sqliteCollationDatabase(c, root, "CREATE TABLE "+live+
				" (id integer primary key, a text, CONSTRAINT ck CHECK (id > 0)); INSERT INTO users VALUES (1, 'x'), (2, NULL);")
			file := filepath.Join(root, "schema.sql")
			c.Assert(os.WriteFile(file, []byte("CREATE TABLE users (id integer primary key, a text NOT NULL DEFAULT 'z');"), 0o600), qt.IsNil)

			plan := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--dry-run")
			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve")

			c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
			c.Assert(strings.Count(plan.Stdout, "INSERT INTO"), qt.Equals, 1, historyComment(plan))
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			var rows, declaration string
			c.Assert(db.QueryRowContext(c.Context(), "SELECT group_concat(id || a, ' ') FROM users").Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "1x 2z")
			c.Assert(db.QueryRowContext(c.Context(), "SELECT sql FROM sqlite_schema WHERE type = 'table' AND lower(name) = 'users'").Scan(&declaration), qt.IsNil)
			c.Assert(declaration, qt.Not(qt.Contains), "CHECK")
		})
	}
}
