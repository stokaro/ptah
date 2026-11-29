//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerSchemaAllFile declares a table, a role and grant, the role's
// permissions on a schema.
func sqlServerSchemaAllFile(grant string) string {
	return "CREATE TABLE dbo.t (id int PRIMARY KEY);\nGO\nCREATE ROLE r;\nGO\n" + grant + "\nGO\n"
}

// TestSQLServerSchemaApplyRefusesAllOnASchemaE2E applies a schema that grants
// ALL on a schema. `ptah schema apply` refuses it before the first statement
// runs, so the table the schema declares beside it is not created, and the
// same schema with the permissions listed applies.
func TestSQLServerSchemaApplyRefusesAllOnASchemaE2E(t *testing.T) {
	c := qt.New(t)
	target := sqlServerBatchScratchDatabase(c)
	refused := filepath.Join(c.TempDir(), "all.sql")
	c.Assert(os.WriteFile(refused, []byte(sqlServerSchemaAllFile("GRANT ALL ON SCHEMA::dbo TO r;")), 0o600), qt.IsNil)
	listed := filepath.Join(c.TempDir(), "listed.sql")
	c.Assert(os.WriteFile(listed, []byte(sqlServerSchemaAllFile("GRANT SELECT, INSERT ON SCHEMA::dbo TO r;")), 0o600), qt.IsNil)

	all := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"schema", "apply", "--db-url", target, "--schema-file", refused, "--auto-approve")
	objectsAfterRefusal := sqlServerUserObjects(c, target)
	applied := clirun.Run(c, clirun.Ptah, clirun.Options{},
		"schema", "apply", "--db-url", target, "--schema-file", listed, "--auto-approve")

	c.Assert(all.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", all.Stdout, all.Stderr))
	c.Assert(all.Stderr, qt.Contains, "sqlserver has no ALL permission on a schema (Msg 4623)")
	c.Assert(all.Stdout+all.Stderr, qt.Not(qt.Contains), "Msg 4623, Level")
	c.Assert(objectsAfterRefusal, qt.HasLen, 0)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerUserObjects(c, target), qt.Contains, "U t")
}
