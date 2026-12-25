//go:build integration

package sqlitecmd_test

import (
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas"
	"ptah.run/internal/cli/root"
)

// A table name may hold a letter that Unicode writes in two ways: U+00E9, or
// an e followed by U+0301. They look the same and are two names to SQLite. An
// inspected file that spells the name in the other way asks for the table to
// be dropped with its rows, so the rows are read back after the apply.
func TestSchemaApplyOfAnInspectedSQLiteSchemaKeepsUnicodeNames(t *testing.T) {
	tests := []struct {
		name            string
		command         func() *cobra.Command
		target, desired string
		scheme          string
	}{
		{name: "compat", command: func() *cobra.Command { return atlas.NewCompatCommand("atlas") },
			target: "--url", desired: "--to", scheme: "file://"},
		{name: "native", command: root.NewRootCommand, target: "--db-url", desired: "--schema-file"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := c.TempDir()
			dbPath := filepath.Join(dir, "app.db")
			seedSQLite(c, dbPath, `
CREATE TABLE "cafe`+"\u0301"+`" (id INTEGER PRIMARY KEY, "note_e`+"\u0301"+`" TEXT DEFAULT 'e`+"\u0301"+`' CHECK ("note_e`+"\u0301"+`" <> 'x'));
CREATE INDEX "index_e`+"\u0301"+`" ON "cafe`+"\u0301"+`" ("note_e`+"\u0301"+`");
CREATE VIEW "view_e`+"\u0301"+`" AS SELECT "note_e`+"\u0301"+`" FROM "cafe`+"\u0301"+`";`)
			seedSQLite(c, dbPath, `INSERT INTO "cafe`+"\u0301"+`" (id) VALUES (1), (2);`)
			url := atlasurl.SQLiteURLFromPath(dbPath)
			schema := filepath.Join(dir, "schema.hcl")
			inspected := runUnicodeNames(c, test.command(), "schema", "inspect", test.target, url)
			c.Assert(os.WriteFile(schema, []byte(inspected), 0o600), qt.IsNil)

			output := runUnicodeNames(c, test.command(), "schema", "apply", test.target, url,
				test.desired, test.scheme+schema, "--auto-approve")

			c.Assert(output, qt.Contains, "Schema is synced")
			c.Assert(sqliteText(c, dbPath, `SELECT group_concat("note_e`+"\u0301"+`", ',') FROM "cafe`+"\u0301"+`"`), qt.Equals, "e\u0301,e\u0301")
			c.Assert(sqliteText(c, dbPath, "SELECT group_concat(name, ',') FROM (SELECT name FROM sqlite_schema ORDER BY name)"), qt.Equals,
				"cafe\u0301,index_e\u0301,view_e\u0301")
		})
	}
}

// runUnicodeNames runs command, requires it to succeed and returns what it
// wrote to standard output.
func runUnicodeNames(c *qt.C, command *cobra.Command, args ...string) string {
	c.Helper()
	var output, diagnostics bytes.Buffer
	command.SetOut(&output)
	command.SetErr(&diagnostics)
	command.SetArgs(args)
	c.Assert(command.ExecuteContext(c.Context()), qt.IsNil, qt.Commentf("%s\n%s", output.String(), diagnostics.String()))
	return output.String()
}

// sqliteText reads one text from the database file.
func sqliteText(c *qt.C, dbPath, query string) string {
	c.Helper()
	db, err := sql.Open("sqlite", dbPath)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(db.Close(), qt.IsNil) }()
	var text string
	c.Assert(db.QueryRowContext(c.Context(), query).Scan(&text), qt.IsNil)
	return text
}
