//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// routinesNamingTheCallerInText declares CALLER, which calls CALLEE, before
// CALLEE, whose body names CALLER followed by a parenthesis only inside a
// string literal and a comment. The server checks the call when it creates
// CALLER, so CALLEE has to exist first.
const routinesNamingTheCallerInText = `CREATE FUNCTION caller() RETURNS integer LANGUAGE sql AS $$SELECT callee()$$;
CREATE FUNCTION callee() RETURNS integer LANGUAGE sql AS $$SELECT length('see caller()') /* not caller() */$$;
`

// TestSchemaApplyCreatesACalleeBeforeACallerItNamesInTextE2E applies the two
// functions to an empty PostgreSQL database. PostgreSQL validates the body of
// a LANGUAGE sql function when it creates it, so CALLER created first is
// refused with `function callee() does not exist`. Read as a call, the name in
// CALLEE's string closes a cycle, the cycle keeps the declared order, and the
// apply fails there (stokaro/ptah#6519). The function call that ends the test
// reads the result back from the server.
func TestSchemaApplyCreatesACalleeBeforeACallerItNamesInTextE2E(t *testing.T) {
	c := qt.New(t)
	target := postgresScratchURLOn(c, dbtarget.PostgreSQL, "routine_text_call")
	schema := writeDeclaredSchemaFile(c, "routines.sql", routinesNamingTheCallerInText)

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())},
		"schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	db, err := sql.Open("pgx", target)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
	var result int
	c.Assert(db.QueryRowContext(c.Context(), "SELECT caller()").Scan(&result), qt.IsNil)
	c.Assert(result, qt.Equals, len("see caller()"))
}

// TestSchemaApplyOracleCreatesACalleeBeforeACallerItNamesInTextE2E is the same
// pair on Oracle, in PL/SQL. Oracle stores CALLER created first INVALID, and
// the apply fails on it, since it reads the errors the server recorded for
// every routine it creates. The callee first, both are VALID.
func TestSchemaApplyOracleCreatesACalleeBeforeACallerItNamesInTextE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE SESSION, CREATE PROCEDURE")
	file := writeDeclaredSchemaFile(c, "routines.hcl", `function "CALLER" {
  lang = "plsql"
  return = "number"
  security = "DEFINER"
  volatility = "VOLATILE"
  as = "BEGIN\n  RETURN CALLEE();\nEND;"
}
function "CALLEE" {
  lang = "plsql"
  return = "number"
  security = "DEFINER"
  volatility = "VOLATILE"
  as = "BEGIN\n  -- see CALLER()\n  RETURN LENGTH('see CALLER()');\nEND;"
}
`)

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute},
		"schema", "apply", "--db-url", account.url, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(oracleFunctionStatuses(oracleFunctionIdentities(c, account.owner)), qt.DeepEquals,
		[]string{"CALLEE VALID", "CALLER VALID"})
	var result int
	c.Assert(account.owner.QueryRowContext(c.Context(), "SELECT CALLER() FROM dual").Scan(&result), qt.IsNil)
	c.Assert(result, qt.Equals, len("see CALLER()"))
}
