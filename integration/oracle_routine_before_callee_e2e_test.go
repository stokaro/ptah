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

// TestSchemaApplyOracleCreatesACalleeBeforeItsCallerE2E applies A_CALLER,
// which returns B_CALLEE without parentheses, as PL/SQL calls a function with
// no arguments, beside B_CALLEE. The plan creates B_CALLEE first; created
// first, A_CALLER would be stored INVALID with PLS-00201 until its first call.
// Both functions read VALID before anything calls them, A_CALLER answers 41,
// and the next plan is empty.
func TestSchemaApplyOracleCreatesACalleeBeforeItsCallerE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE SESSION, CREATE PROCEDURE")
	file := writeDeclaredSchemaFile(c, "callers.hcl", `function "A_CALLER" {
  lang = "plsql"
  return = "number"
  security = "DEFINER"
  volatility = "VOLATILE"
  as = "BEGIN\n  RETURN b_callee;\nEND;"
}
function "B_CALLEE" {
  lang = "plsql"
  return = "number"
  security = "DEFINER"
  volatility = "VOLATILE"
  as = "BEGIN\n  RETURN 41;\nEND;"
}
`)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute}

	plan := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", file, "--dry-run")
	applied := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", file, "--auto-approve")
	statuses := oracleFunctionStatuses(oracleFunctionIdentities(c, account.owner))
	again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", account.url, "--schema-file", file, "--dry-run")

	c.Assert(plan.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", plan.Stdout, plan.Stderr))
	c.Assert(plan.Stdout, qt.Matches, `(?s).*FUNCTION "?B_CALLEE.*FUNCTION "?A_CALLER.*`)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(statuses, qt.DeepEquals, []string{"A_CALLER VALID", "B_CALLEE VALID"})
	c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(a_caller) FROM dual"), qt.DeepEquals, []string{"41"})
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// TestMigrationsUpOracleCompilesARoutineCreatedBeforeItsCalleeE2E runs one
// file that creates a_caller, which calls b_callee(), and then b_callee, each
// ended by a `/` line. Oracle stores a_caller INVALID with PLS-00201 when its
// statement returns. The file is judged after its last statement: a_caller is
// compiled again once b_callee exists, both read VALID before anything calls
// them, the revision is recorded, and a_caller answers 42. Judged when its
// statement returns, a_caller fails the run and leaves the revision dirty.
func TestMigrationsUpOracleCompilesARoutineCreatedBeforeItsCalleeE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE SESSION, CREATE PROCEDURE")
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_callers.up.sql"), []byte(
		"CREATE OR REPLACE FUNCTION a_caller RETURN NUMBER IS\nBEGIN\n  RETURN b_callee() + 1;\nEND;\n/\n"+
			"CREATE OR REPLACE FUNCTION b_callee RETURN NUMBER IS\nBEGIN\n  RETURN 41;\nEND;\n/\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_callers.down.sql"),
		[]byte("DROP FUNCTION a_caller;\nDROP FUNCTION b_callee;\n"), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)
	statuses := oracleFunctionStatuses(oracleFunctionIdentities(c, account.owner))
	status := clirun.Run(c, clirun.Ptah, options, "migrations", "status", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(statuses, qt.DeepEquals, []string{"A_CALLER VALID", "B_CALLEE VALID"})
	c.Assert(status.Stdout, qt.Not(qt.Contains), "Dirty migration state detected")
	c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(a_caller()) FROM dual"), qt.DeepEquals, []string{"42"})
}
