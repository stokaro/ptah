//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyOracleNestedTypesE2E creates object types that name one
// another, with inner names that sort before and after the outer one, and
// then drops them. Created in name order the outer type is INVALID, and the
// apply fails; dropped in name order the inner one answers ORA-02303.
func TestSchemaApplyOracleNestedTypesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE TYPE")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
	const table = "CREATE TABLE t (id NUMBER(10) PRIMARY KEY);\n"
	const types = "SELECT object_name || ' ' || status FROM user_objects WHERE object_type = 'TYPE' ORDER BY 1"
	apply := func(schema string) {
		applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file",
			writeDeclaredSchema(c, schema), "--auto-approve")
		c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	}

	apply(table + "CREATE TYPE a_zip AS OBJECT (code VARCHAR2(10));\n" +
		"CREATE TYPE z_street AS OBJECT (name VARCHAR2(100));\n" +
		"CREATE TYPE address AS OBJECT (street z_street, zip a_zip);\n")
	c.Assert(oracleTexts(c, account.owner, types), qt.DeepEquals, []string{"ADDRESS VALID", "A_ZIP VALID", "Z_STREET VALID"})

	apply(table)
	c.Assert(oracleTexts(c, account.owner, types), qt.HasLen, 0)
}
