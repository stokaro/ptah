//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// TestMigrationsOracleMLEModuleE2E applies CREATE MLE MODULE, whose JavaScript
// holds semicolons and slashes and ends at the `/` line, between two tables.
// Cut at the code's first semicolon, the server received the header and the
// code's first lines as the module, and the rest of the code as statements of
// their own. Sent whole, the server receives every line of the code and
// nothing after the `/` line: the slim image CI runs has no MLE, so it refuses
// that statement with ORA-00439, the table before it exists, and the
// statement after it is never sent.
func TestMigrationsOracleMLEModuleE2E(t *testing.T) {
	c := qt.New(t)
	// Oracle 23: CREATE MLE is a privilege 19c and 21 do not have, and the
	// grant answers ORA-00990 there.
	account := newOracleRoutineAccountOn(c, dbtarget.OracleAdmin23, "CREATE PROCEDURE, CREATE MLE")
	grantOracleJavaScript(c, dbtarget.OracleAdmin23, account.name)
	const module = "CREATE OR REPLACE MLE MODULE plu_mod LANGUAGE JAVASCRIPT AS\n" +
		"// the next number; read whole\n" +
		"export function next(a) {\n" +
		"  const b = a + 1;\n" +
		"  return b / 1;\n" +
		"}"
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_module.up.sql", "CREATE TABLE before_module (id NUMBER);\n"+module+"\n/\nCREATE TABLE after_module (id NUMBER);\n")
	writeRoutineMigration(c, dir, "1700000000_module.down.sql", "DROP MLE MODULE plu_mod;\nDROP TABLE after_module;\nDROP TABLE before_module;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(up.Stderr, qt.Contains, "ORA-00439: feature not enabled: MLE")
	c.Assert(up.Stderr, qt.Contains, "SQL: "+module+"\n")
	c.Assert(up.Stderr, qt.Not(qt.Contains), "after_module")
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{"BEFORE_MODULE TABLE VALID"})
}
