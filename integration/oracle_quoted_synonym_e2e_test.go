//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleQuotedSynonymsE2E applies synonyms whose names and
// targets only a quoted spelling reaches, each beside its bare namesake.
// Written bare, the alias and its target are the namesakes: `CREATE SYNONYM aL
// FOR mixedCase` creates AL for MIXEDCASE. The file, and what an inspection
// writes as SQL and as HCL, compare equal to the account, and a file without
// the quoted alias drops that one alone.
func TestSchemaApplyOracleQuotedSynonymsE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE SYNONYM")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	const tables = `CREATE TABLE "mixedCase" (id NUMBER(9) PRIMARY KEY);` + "\n" + `CREATE TABLE mixedCase (id NUMBER(9) PRIMARY KEY);` + "\n"
	const bare = "CREATE SYNONYM aL FOR mixedCase;\n"
	declared := writeDeclaredSchema(c, tables+bare+`CREATE SYNONYM "aL" FOR "mixedCase";`+"\n"+`CREATE SYNONYM q FOR `+account.name+`."mixedCase";`+"\n")

	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", declared, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	const held = "SELECT synonym_name || ' ' || table_name FROM user_synonyms ORDER BY 1"
	c.Assert(oracleTexts(c, account.owner, held), qt.DeepEquals, []string{"AL MIXEDCASE", "Q mixedCase", "aL mixedCase"})
	files := []string{declared}
	for _, format := range []string{"sql", "hcl"} {
		inspected := clirun.Run(c, clirun.Ptah, options, "schema", "inspect", "--db-url", account.url, "--format", format)
		c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
		files = append(files, writeSchemaFileNamed(c, "inspected."+format, inspected.Stdout))
	}
	for _, schemaFile := range files {
		again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--dry-run")
		c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("%s\nstdout:\n%s\nstderr:\n%s", schemaFile, again.Stdout, again.Stderr))
		c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", qt.Commentf("%s", schemaFile))
	}

	dropped := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file",
		writeDeclaredSchema(c, tables+bare), "--auto-approve", "--exclude", "Q[type=synonym]")
	c.Assert(dropped.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", dropped.Stdout, dropped.Stderr))
	c.Assert(oracleTexts(c, account.owner, held), qt.DeepEquals, []string{"AL MIXEDCASE", "Q mixedCase"})
}

// writeSchemaFileNamed writes a schema file under a name of its own, whose
// extension says which reader takes it.
func writeSchemaFileNamed(c *qt.C, name, content string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), name)
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return path
}

// TestSchemaApplyOracleSynonymTargetsWithSpaces_HappyPathE2E applies a synonym
// for a table whose name begins or ends with a space, beside the table that has
// the rest of the name. Oracle holds two tables, so a target that lost its
// space names the other one.
func TestSchemaApplyOracleSynonymTargetsWithSpaces_HappyPathE2E(t *testing.T) {
	tests := []struct{ name, table string }{
		{name: "in front", table: " ORDERS"},
		{name: "behind", table: "ORDERS "},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			account := newOracleRoutineAccountWithPrivileges(c, "CREATE SYNONYM")
			declared := writeDeclaredSchema(c, `CREATE TABLE orders (id NUMBER(9) PRIMARY KEY);
CREATE TABLE "`+test.table+`" (id NUMBER(9) PRIMARY KEY);
CREATE SYNONYM s1 FOR "`+test.table+`";
CREATE SYNONYM s2 FOR `+account.name+`."`+test.table+`";
CREATE SYNONYM s3 FOR orders;
`)

			applied := runPtahIn(c, "schema", "apply", "--db-url", account.url, "--schema-file", declared, "--auto-approve")
			again := runPtahIn(c, "schema", "apply", "--db-url", account.url, "--schema-file", declared, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(oracleTexts(c, account.owner, "SELECT synonym_name || '[' || table_name || ']' FROM user_synonyms ORDER BY 1"),
				qt.DeepEquals, []string{"S1[" + test.table + "]", "S2[" + test.table + "]", "S3[ORDERS]"})
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}
