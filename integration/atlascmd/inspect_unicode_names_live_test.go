//go:build integration

package atlas_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/root"
	"ptah.run/internal/dbtarget"
)

// decomposedCafe is a name whose last letter is an e followed by U+0301. The
// one letter U+00E9 looks the same and names another object. It is written as
// an escape because an editor may write the one letter instead.
const decomposedCafe = "cafe\u0301"

// decomposedNames is source with @ for the decomposed name.
func decomposedNames(source string) string { return strings.ReplaceAll(source, "@", decomposedCafe) }

// TestSchemaApplyOfAnInspectedSchemaKeepsUnicodeNames inspects a database
// whose names Unicode NFC would change, and applies the file to the same
// database. A file with the composed names asks for the tables to be dropped
// and for empty ones in their place, so the rows and the identity of every
// object are read back.
func TestSchemaApplyOfAnInspectedSchemaKeepsUnicodeNames(t *testing.T) {
	c := qt.New(t)
	admin := dbtarget.URL(c, dbtarget.PostgreSQL)
	setup := []string{
		decomposedNames(`CREATE TYPE "mood_@" AS ENUM ('sad_@', 'glad')`),
		decomposedNames(`CREATE SEQUENCE "seq_@"`),
		decomposedNames(`CREATE TABLE "@" (
  "id_@" integer PRIMARY KEY,
  "note_@" text NOT NULL DEFAULT 'none_@' CONSTRAINT "check_@" CHECK ("note_@" <> 'x_@'),
  "mood" "mood_@" NOT NULL DEFAULT 'sad_@')`),
		decomposedNames(`COMMENT ON TABLE "@" IS 'table @'`),
		decomposedNames(`CREATE INDEX "index_@" ON "@" ("note_@") WHERE "note_@" <> 'y_@'`),
		decomposedNames(`CREATE TABLE "orders" ("ref_@" integer CONSTRAINT "fk_@" REFERENCES "@" ("id_@"))`),
		decomposedNames(`CREATE VIEW "view_@" AS SELECT "note_@", '@' AS "word_@" FROM "@"`),
		decomposedNames(`CREATE FUNCTION "function_@"("arg_@" integer) RETURNS text LANGUAGE sql AS $$ SELECT '@'::text $$`),
		decomposedNames(`INSERT INTO "@" ("id_@") VALUES (1), (2)`),
		decomposedNames(`INSERT INTO "orders" VALUES (1)`),
	}
	const objects = `SELECT string_agg(name, ',' ORDER BY name) FROM (
  SELECT oid::text || ' ' || relname AS name FROM pg_class WHERE relnamespace = 'public'::regnamespace
  UNION ALL SELECT oid::text || ' ' || conname FROM pg_constraint WHERE connamespace = 'public'::regnamespace
  UNION ALL SELECT oid::text || ' ' || typname FROM pg_type WHERE typnamespace = 'public'::regnamespace
  UNION ALL SELECT oid::text || ' ' || proname FROM pg_proc WHERE pronamespace = 'public'::regnamespace
) AS objects`

	tests := []struct {
		name    string
		command func() *cobra.Command
		// target and desired name the flags that take the database and the file.
		target, desired string
		scheme          string
	}{
		{name: "compat", command: compatCommand, target: "--url", desired: "--to", scheme: "file://"},
		{name: "native", command: root.NewRootCommand, target: "--db-url", desired: "--schema-file"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := newCleanGateDatabase(c, admin, setup)
			dev := newCleanGateDatabase(c, admin, nil)
			before := unicodeNamesText(c, url, objects)
			c.Assert(strings.Count(before, "\u0301"), qt.Not(qt.Equals), 0)
			schema := filepath.Join(c.TempDir(), "schema.hcl")
			inspected := runUnicodeNames(c, test.command(), "schema", "inspect", test.target, url)
			c.Assert(os.WriteFile(schema, []byte(inspected), 0o600), qt.IsNil)

			output := runUnicodeNames(c, test.command(), "schema", "apply", test.target, url,
				test.desired, test.scheme+schema, "--dev-url", dev, "--auto-approve")

			c.Assert(output, qt.Contains, "Schema is synced")
			c.Assert(unicodeNamesText(c, url, objects), qt.Equals, before)
			c.Assert(unicodeNamesText(c, url, decomposedNames(`SELECT string_agg("note_@", ',') FROM "@"`)), qt.Equals,
				decomposedNames("none_@,none_@"))
			c.Assert(unicodeNamesText(c, url, `SELECT count(*)::text FROM "orders"`), qt.Equals, "1")
		})
	}
}

// TestSchemaApplyOfAnInspectedSchemaKeepsUnicodeNamesMySQL is the same on
// MySQL, whose catalog compares a composed and a decomposed name as equal in
// some of its columns.
func TestSchemaApplyOfAnInspectedSchemaKeepsUnicodeNamesMySQL(t *testing.T) {
	c := qt.New(t)
	admin := dbtarget.URL(c, dbtarget.MySQLAdmin)
	url := createSkipMySQLDatabase(c, admin, "ptah8908_target")
	dev := createSkipMySQLDatabase(c, admin, "ptah8908_dev")
	namedSchemaExec(c, url, decomposedNames("CREATE TABLE `@` (`id_@` int NOT NULL PRIMARY KEY, "+
		"`note_@` varchar(40) NOT NULL DEFAULT 'none_@' COMMENT 'column @', "+
		"`mood` enum('sad_@','glad') NOT NULL DEFAULT 'sad_@', KEY `index_@` (`note_@`)) CHARSET=utf8mb4 COMMENT 'table @'"))
	namedSchemaExec(c, url, decomposedNames("INSERT INTO `@` (`id_@`) VALUES (1), (2)"))
	const objects = `SELECT GROUP_CONCAT(HEX(CONCAT(table_name, '.', column_name, '.', column_type)) ORDER BY table_name, ordinal_position)
FROM information_schema.columns WHERE table_schema = DATABASE()`
	before := unicodeNamesText(c, url, objects)
	schema := filepath.Join(c.TempDir(), "schema.hcl")
	inspected := runUnicodeNames(c, compatCommand(), "schema", "inspect", "--url", url)
	c.Assert(os.WriteFile(schema, []byte(inspected), 0o600), qt.IsNil)

	output := runUnicodeNames(c, compatCommand(), "schema", "apply", "--url", url, "--to", "file://"+schema, "--dev-url", dev, "--auto-approve")

	c.Assert(output, qt.Contains, "Schema is synced")
	c.Assert(unicodeNamesText(c, url, objects), qt.Equals, before)
	c.Assert(unicodeNamesText(c, url, decomposedNames("SELECT GROUP_CONCAT(HEX(CONCAT(`note_@`, `mood`))) FROM `@`")), qt.Equals,
		unicodeNamesText(c, url, decomposedNames("SELECT CONCAT(HEX('none_@sad_@'), ',', HEX('none_@sad_@'))")))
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

// unicodeNamesText reads one text from the database url names.
func unicodeNamesText(c *qt.C, url, query string) string {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(context.Background(), url)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(conn)
	var text string
	c.Assert(conn.QueryRowContext(c.Context(), query).Scan(&text), qt.IsNil)
	return text
}
