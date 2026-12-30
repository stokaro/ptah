//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsOracleColumnNamedFunctionE2E applies, with no `/` line, a
// package body whose function selects a column named FUNCTION with an IS NULL
// condition, a procedure updating a column named PROCEDURE, and a cursor over
// the first column in a declaration section, each followed by a table. SQL
// reserves neither word, so the columns are valid; read as subprogram headers,
// the IS of IS NULL opened a block nothing closed, and the migration was
// refused as one that ends inside a unit. Applied whole, every unit is VALID,
// the tables after them exist, and the function reads the column.
func TestMigrationsOracleColumnNamedFunctionE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_fcol.up.sql", `CREATE TABLE plu_fcol (id NUMBER, function NUMBER, procedure NUMBER);
INSERT INTO plu_fcol VALUES (NULL, 7, NULL);
CREATE OR REPLACE PACKAGE plu_fpkg AS FUNCTION g RETURN NUMBER; END plu_fpkg;
CREATE OR REPLACE PACKAGE BODY plu_fpkg AS
  CURSOR c IS SELECT function FROM plu_fcol WHERE id IS NULL;
  FUNCTION g RETURN NUMBER IS v NUMBER;
  BEGIN
    SELECT function INTO v FROM plu_fcol WHERE id IS NULL AND ROWNUM = 1;
    RETURN v;
  END g;
END plu_fpkg;
CREATE TABLE after_fcol (id NUMBER);
CREATE OR REPLACE PROCEDURE plu_pcol AS
BEGIN
  UPDATE plu_fcol SET procedure = 1 WHERE procedure IS NULL;
END;
CREATE TABLE after_pcol (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_fcol.down.sql",
		"DROP PROCEDURE plu_pcol;\nDROP PACKAGE plu_fpkg;\nDROP TABLE after_pcol;\nDROP TABLE after_fcol;\nDROP TABLE plu_fcol;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{
		"AFTER_FCOL TABLE VALID", "AFTER_PCOL TABLE VALID", "PLU_FCOL TABLE VALID", "PLU_FPKG PACKAGE BODY VALID",
		"PLU_FPKG PACKAGE VALID", "PLU_PCOL PROCEDURE VALID",
	})
	c.Assert(oracleTexts(c, account.owner, "SELECT TO_CHAR(plu_fpkg.g()) FROM dual"), qt.DeepEquals, []string{"7"})
}
