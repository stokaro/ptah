//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// unterminatedGroupCase is one engine's schema file, whole and with a closing
// parenthesis missing, and the position the refusal names.
type unterminatedGroupCase struct {
	name    string
	target  func(c *qt.C) string
	correct string
	broken  string
	wantAt  string
}

// TestSchemaApplyRefusesAnUnterminatedGroupE2E builds a database from a schema
// file, then applies the file again with one closing parenthesis missing from
// an ALTER TABLE. The file is refused, and the table declared after the typo
// keeps its row. Read on to the end of the file, the group holds that table's
// declaration, and the plan drops it (stokaro/ptah#7651).
func TestSchemaApplyRefusesAnUnterminatedGroupE2E(t *testing.T) {
	tests := []unterminatedGroupCase{
		{
			name:    "sqlite type",
			target:  sqliteScratchURL,
			correct: "CREATE TABLE t (a int);\nALTER TABLE t ADD COLUMN x varchar(20);\nCREATE TABLE u (id int);\n",
			broken:  "CREATE TABLE t (a int);\nALTER TABLE t ADD COLUMN x varchar(20;\nCREATE TABLE u (id int);\n",
			wantAt:  "schema.sql:2:35: ",
		},
		{
			name:    "postgresql generated column",
			target:  replayScratchURL,
			correct: "CREATE TABLE t (a int);\nALTER TABLE t ADD COLUMN x int GENERATED ALWAYS AS (a+1) STORED;\nCREATE TABLE u (id int);\n",
			broken:  "CREATE TABLE t (a int);\nALTER TABLE t ADD COLUMN x int GENERATED ALWAYS AS (a+1;\nCREATE TABLE u (id int);\n",
			wantAt:  "schema.sql:2:52: ",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := test.target(c)
			built := runPtahIn(c, "schema", "apply", "--db-url", target,
				"--schema-file", writeDeclaredSchemaFile(c, "schema.sql", test.correct), "--auto-approve")
			c.Assert(built.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", built.Stdout, built.Stderr))
			_, err := connectDevDialect(c, target).ExecContext(c.Context(), "INSERT INTO u VALUES (1)")
			c.Assert(err, qt.IsNil)

			applied := runPtahIn(c, "schema", "apply", "--db-url", target,
				"--schema-file", writeDeclaredSchemaFile(c, "schema.sql", test.broken), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", applied.Stdout))
			c.Assert(applied.Stderr, qt.Contains, test.wantAt)
			c.Assert(applied.Stderr, qt.Contains, "unterminated")
			c.Assert(heldColumns(c, target, "SELECT count(*) FROM u"), qt.Equals, "1")
		})
	}
}

// replayScratchURL returns the URL of a PostgreSQL database of the test's own.
func replayScratchURL(c *qt.C) string {
	c.Helper()
	target, _ := scratchReplayDatabase(c)
	return target
}
