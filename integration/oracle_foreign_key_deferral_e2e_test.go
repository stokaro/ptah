//go:build integration

package integration_test

import (
	"os"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleDeferredKeyAroundAColumnChangeE2E changes the type of
// the columns of two deferred foreign keys: one into another table, and one a
// table has on itself, written on its column. A plan drops each key, changes
// the columns and puts the key back, and the key checks at COMMIT as it did.
// Put back without its clause, an INSERT of a child before its parent fails.
func TestSchemaApplyOracleDeferredKeyAroundAColumnChangeE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE VIEW")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	const schema = "CREATE TABLE p (id NUMBER(10) PRIMARY KEY);\n" +
		"CREATE TABLE c (id NUMBER(10) PRIMARY KEY,\n" +
		"  pid NUMBER(10) CONSTRAINT c_fk REFERENCES p (id) DEFERRABLE INITIALLY DEFERRED,\n" +
		"  parent NUMBER(10) CONSTRAINT c_self REFERENCES c (id) DEFERRABLE INITIALLY DEFERRED);\n"
	const keys = "SELECT constraint_name || ' ' || deferrable || ' ' || deferred FROM user_constraints WHERE constraint_type = 'R' ORDER BY 1"

	for _, declared := range []string{schema, strings.ReplaceAll(schema, "NUMBER(10)", "NUMBER(12)")} {
		schemaFile := writeDeclaredSchema(c, declared)
		applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--auto-approve")
		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
		c.Assert(oracleTexts(c, account.owner, keys), qt.DeepEquals, []string{"C_FK DEFERRABLE DEFERRED", "C_SELF DEFERRABLE DEFERRED"},
			qt.Commentf("stdout:\n%s", applied.Stdout))
		again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", schemaFile, "--dry-run")
		c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", again.Stderr))
		c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
	}
}
