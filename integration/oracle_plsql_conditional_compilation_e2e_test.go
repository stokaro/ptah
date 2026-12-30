//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsOracleConditionalCompilationE2E applies, with no `/` line, a
// package body whose declaration section holds conditional compilation
// directives before its subprograms, and a function whose parameter default
// holds the AS of a CAST, each followed by a table. Read as text after a
// directive, the subprogram's header opened nothing, its body's END closed the
// unit, and the rest of the unit reached the server as statements of its own.
// Applied whole, every unit is VALID, the tables after them exist, and the
// package and the function return what their selected branches compute.
func TestMigrationsOracleConditionalCompilationE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_cc.up.sql", `CREATE OR REPLACE PACKAGE plu_ccpk AS
  FUNCTION f RETURN NUMBER;
  PROCEDURE p;
END plu_ccpk;
CREATE OR REPLACE PACKAGE BODY plu_ccpk AS
  $IF DBMS_DB_VERSION.VER_LE_19 $THEN
  g_old NUMBER;
  PROCEDURE old_p IS BEGIN NULL; END old_p;
  $END
  $IF DBMS_DB_VERSION.VER_LE_11 $THEN $ERROR 'too old' $END $END
  $IF DBMS_DB_VERSION.VER_LE_19 $THEN FUNCTION h RETURN NUMBER IS
  $ELSE FUNCTION h RETURN NUMBER DETERMINISTIC IS
  $END
  BEGIN
    RETURN 7;
  END h;
  FUNCTION f RETURN NUMBER IS BEGIN RETURN h; END f;
  PROCEDURE p IS BEGIN NULL; END p;
END plu_ccpk;
CREATE TABLE after_ccpk (id NUMBER);
CREATE OR REPLACE FUNCTION plu_ccdef(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER IS
  FUNCTION g RETURN NUMBER IS BEGIN RETURN 2; END;
BEGIN
  RETURN g + p;
END;
CREATE TABLE after_ccdef (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_cc.down.sql",
		"DROP PACKAGE plu_ccpk;\nDROP FUNCTION plu_ccdef;\nDROP TABLE after_ccpk;\nDROP TABLE after_ccdef;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{
		"AFTER_CCDEF TABLE VALID", "AFTER_CCPK TABLE VALID", "PLU_CCDEF FUNCTION VALID",
		"PLU_CCPK PACKAGE BODY VALID", "PLU_CCPK PACKAGE VALID",
	})
	c.Assert(oracleTexts(c, account.owner, "SELECT plu_ccpk.f || ',' || plu_ccdef FROM dual"), qt.DeepEquals, []string{"7,3"})
}

// TestMigrationsOracleUnitWhoseBranchesEachEndItE2E applies a function whose
// conditional compilation branches each end its outermost block, followed by
// a `/` line and a table. Cut at the first END;, the rest of the function
// reached the server as statements of its own, one of them an END read as
// transaction control. Sent whole, the function is VALID, returns what its
// selected branch computes, and the table after it exists.
func TestMigrationsOracleUnitWhoseBranchesEachEndItE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_branches.up.sql", `CREATE OR REPLACE FUNCTION plu_ccend RETURN NUMBER IS
BEGIN
  $IF DBMS_DB_VERSION.VER_LE_11 $THEN RETURN 1; END;
  $ELSE RETURN 2; END;
  $END
/
CREATE TABLE after_ccend (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_branches.down.sql", "DROP FUNCTION plu_ccend;\nDROP TABLE after_ccend;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{
		"AFTER_CCEND TABLE VALID", "PLU_CCEND FUNCTION VALID",
	})
	c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(plu_ccend) FROM dual"), qt.DeepEquals, []string{"2"})
}
