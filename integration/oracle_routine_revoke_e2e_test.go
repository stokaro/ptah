//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// Oracle names a function in a GRANT as it names a table, and Ptah renders no
// grant or revoke that names one after FUNCTION or PROCEDURE. A declared
// REVOKE ON FUNCTION is refused by the renderer before anything changes, for a
// function the plan creates too: left out of the plan as a revoke with nothing
// to take, the declaration would apply in silence.
func TestSchemaApplyOracleRefusesARevokeOnAFunctionItCreatesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccount(c)
	apply := account.applier(c, `//ptah:schema:function name="rt" returns="NUMBER" language="plsql" body="BEGIN RETURN 1; END;"`,
		"CREATE ROLE {role};\nREVOKE EXECUTE ON FUNCTION rt() FROM {role};\n")

	applied := apply("--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains,
		"REVOKE ON FUNCTION rt: privileges on routines are modeled for PostgreSQL, MySQL and MariaDB only, not oracle")
	c.Assert(oracleObjectsNamedRT(c, account.owner), qt.Equals, 0)
}
