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

// brokenRoutineBody calls a function no schema declares, so the server cannot
// compile the routine that holds it.
const brokenRoutineBody = "BEGIN\n  RETURN no_such_function(1);\nEND;"

// TestSchemaApplyOracleFailsOnARoutineThatDoesNotCompileE2E applies a function
// whose body names a function that does not exist. Oracle stores it INVALID
// and answers the CREATE with success, so the apply reads the errors the
// server recorded and fails, naming the function and the first error. The
// catalog read proves the failure is the server's: the function is there,
// INVALID. Without the read the apply exits 0 and prints that it completed.
func TestSchemaApplyOracleFailsOnARoutineThatDoesNotCompileE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE SESSION, CREATE PROCEDURE")
	file := writeDeclaredSchemaFile(c, "broken.hcl", `function "BROKEN_F" {
  lang = "plsql"
  return = "number"
  security = "DEFINER"
  volatility = "VOLATILE"
  as = "BEGIN\n  RETURN no_such_function(1);\nEND;"
}
`)

	applied := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute},
		"schema", "apply", "--db-url", account.url, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(applied.Stderr, qt.Contains, "FUNCTION BROKEN_F was created with compilation errors and is INVALID")
	c.Assert(applied.Stderr, qt.Contains, "PLS-00201: identifier 'NO_SUCH_FUNCTION' must be declared")
	c.Assert(applied.Stdout, qt.Not(qt.Contains), "Schema apply completed successfully.")
	c.Assert(oracleFunctionStatuses(oracleFunctionIdentities(c, account.owner)), qt.DeepEquals, []string{"BROKEN_F INVALID"})
}

// TestMigrationsUpOracleFailsOnARoutineThatDoesNotCompileE2E runs a migration
// whose file creates the same function. `migrations up` sends the statement
// through the writer `schema apply` uses, so it fails the same way, and the
// revision is left dirty with the compilation error, rather than recorded as
// applied.
func TestMigrationsUpOracleFailsOnARoutineThatDoesNotCompileE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE SESSION, CREATE PROCEDURE")
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_broken.up.sql"),
		[]byte("CREATE OR REPLACE FUNCTION broken_f RETURN NUMBER IS\n"+brokenRoutineBody+"\n"), 0o600), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(dir, "20260101000000_broken.down.sql"),
		[]byte("DROP FUNCTION broken_f;\n"), 0o600), qt.IsNil)
	options := clirun.Options{Dir: c.TempDir(), Timeout: 3 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)
	status := clirun.Run(c, clirun.Ptah, options, "migrations", "status", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(up.Stderr, qt.Contains, "FUNCTION BROKEN_F was created with compilation errors and is INVALID")
	c.Assert(up.Stderr, qt.Contains, "PLS-00201: identifier 'NO_SUCH_FUNCTION' must be declared")
	c.Assert(status.Stdout, qt.Contains, "Dirty migration state detected")
	c.Assert(status.Stdout, qt.Contains, "FUNCTION BROKEN_F was created with compilation errors and is INVALID")
	c.Assert(oracleFunctionStatuses(oracleFunctionIdentities(c, account.owner)), qt.DeepEquals, []string{"BROKEN_F INVALID"})
}
