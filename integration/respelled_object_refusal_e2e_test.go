//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// respelledObjectCases are databases holding a table or a column under a
// quoted name, and a file that declares it unquoted, which the engine reads as
// another name and Unicode case folding reads as the same one (stokaro/ptah#7185).
// Measured on Oracle Free 23 with a binary built before the refusal, the plan
// was `CREATE TABLE "ÉTÉ"` and `DROP TABLE "été" PURGE`, or `ADD ("PRÉNOM"
// ...)` and `DROP COLUMN "prénom"`.
var respelledObjectCases = []struct {
	name   string
	target func(c *qt.C) string
	held   []string
	file   string
	// refusal and rename are what the error says: the data the drop would
	// lose, and the end of the statement that keeps it.
	refusal, rename string
	// heldCount and declaredCount count the rows or values through the held
	// spelling and through the declared one.
	heldCount, declaredCount string
}{
	{
		name:   "an Oracle table",
		target: oracleScratchURL,
		held: []string{
			`CREATE TABLE "été" (id NUMBER PRIMARY KEY, n NUMBER)`,
			`INSERT INTO "été" VALUES (1, 7)`,
			`INSERT INTO "été" VALUES (2, 8)`,
		},
		file:          "CREATE TABLE été (id NUMBER PRIMARY KEY, n NUMBER);\n",
		refusal:       `whose names differ only in case, and the rows of`,
		rename:        `"été" RENAME TO "ÉTÉ"`,
		heldCount:     `SELECT TO_CHAR(COUNT(*)) FROM "été"`,
		declaredCount: `SELECT TO_CHAR(COUNT(*)) FROM été`,
	},
	{
		name:   "an Oracle column",
		target: oracleScratchURL,
		held: []string{
			`CREATE TABLE gens (id NUMBER PRIMARY KEY, "prénom" VARCHAR2(40))`,
			`INSERT INTO gens VALUES (1, 'Anne')`,
			`INSERT INTO gens VALUES (2, 'Brigitte')`,
		},
		file:          "CREATE TABLE gens (id NUMBER PRIMARY KEY, prénom VARCHAR2(40));\n",
		refusal:       `and the values of prénom would be lost`,
		rename:        `RENAME COLUMN "prénom" TO "PRÉNOM"`,
		heldCount:     `SELECT TO_CHAR(COUNT("prénom")) FROM gens`,
		declaredCount: `SELECT TO_CHAR(COUNT(prénom)) FROM gens`,
	},
	{
		name:   "a PostgreSQL table",
		target: func(c *qt.C) string { return postgresScratchURLOn(c, dbtarget.PostgreSQL, "ptah_respelled_table") },
		held: []string{
			`CREATE TABLE "Users" (id int PRIMARY KEY, n int)`,
			`INSERT INTO "Users" VALUES (1, 7), (2, 8)`,
		},
		file:          "CREATE TABLE users (id int PRIMARY KEY, n int);\n",
		refusal:       `whose names differ only in case, and the rows of public.Users would be lost`,
		rename:        `ALTER TABLE "public"."Users" RENAME TO "users"`,
		heldCount:     `SELECT count(*)::text FROM "Users"`,
		declaredCount: `SELECT count(*)::text FROM users`,
	},
	{
		name:   "a PostgreSQL column",
		target: func(c *qt.C) string { return postgresScratchURLOn(c, dbtarget.PostgreSQL, "ptah_respelled_column") },
		held: []string{
			`CREATE TABLE people (id int PRIMARY KEY, "Name" text)`,
			`INSERT INTO people VALUES (1, 'Anne'), (2, 'Brigitte')`,
		},
		file:          "CREATE TABLE people (id int PRIMARY KEY, name text);\n",
		refusal:       `and the values of Name would be lost`,
		rename:        `ALTER TABLE "public"."people" RENAME COLUMN "Name" TO "name"`,
		heldCount:     `SELECT count("Name")::text FROM people`,
		declaredCount: `SELECT count(name)::text FROM people`,
	},
}

// respelledRename finds the statement the refusal names.
var respelledRename = regexp.MustCompile(`before the plan runs: (.+?)\. To drop`)

// heldRespelledObject builds a scratch database holding the case's object
// with its rows, and returns its URL and the path of the case's file.
func heldRespelledObject(c *qt.C, target func(c *qt.C) string, held []string, file string) (url, path string) {
	c.Helper()
	url = target(c)
	conn := connectDevDialect(c, url)
	for _, statement := range held {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	path = filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(file), 0o600), qt.IsNil)
	return url, path
}

// The apply refuses before it runs a statement, so the rows stay where they
// were. The statement the refusal names renames the object, and the next
// apply finds it where the file declares it and plans nothing.
func TestSchemaApplyRefusesARespelledTableOrColumnE2E(t *testing.T) {
	for _, test := range respelledObjectCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url, file := heldRespelledObject(c, test.target, test.held, test.file)
			args := []string{"schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve"}

			refused := runPtahIn(c, args...)

			c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, test.refusal)
			c.Assert(refused.Stderr, qt.Contains, test.rename)
			c.Assert(catalogReadBack(c, url, []string{test.heldCount}), qt.DeepEquals, [][]string{{"2"}})

			statement := respelledRename.FindStringSubmatch(refused.Stderr)
			c.Assert(statement, qt.HasLen, 2, qt.Commentf("stderr:\n%s", refused.Stderr))
			_, err := connectDevDialect(c, url).ExecContext(c.Context(), statement[1])
			c.Assert(err, qt.IsNil, qt.Commentf("%s", statement[1]))
			renamed := runPtahIn(c, args...)

			c.Assert(renamed.ExitCode, qt.Equals, 0, historyComment(renamed))
			c.Assert(renamed.Stdout, qt.Contains, "Schema is synced")
			c.Assert(catalogReadBack(c, url, []string{test.declaredCount}), qt.DeepEquals, [][]string{{"2"}})
		})
	}
}

// The control: --recreate-moved-tables asks for the drop and the create, and
// the object the file declares is created empty. A refusal that also stopped
// a requested plan would pass the test above.
func TestSchemaApplyRecreatesARespelledTableOrColumnOnRequestE2E(t *testing.T) {
	for _, test := range respelledObjectCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url, file := heldRespelledObject(c, test.target, test.held, test.file)

			applied := runPtahIn(c, "schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve",
				"--recreate-moved-tables")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(catalogReadBack(c, url, []string{test.declaredCount}), qt.DeepEquals, [][]string{{"0"}})
		})
	}
}
