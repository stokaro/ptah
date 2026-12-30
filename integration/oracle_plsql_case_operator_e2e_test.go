//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsOracleCaseBeforeAnOperatorE2E applies, with no `/` line, a
// function and a trigger that each join two CASE expressions with ||, each
// followed by a table. Read as END CASE, the second CASE's END closed the
// unit's body, and the rest of the unit became statements of their own, which
// the migrator refused. Applied whole, both units are VALID, the tables after
// them exist, and the function and the trigger compute both CASE expressions.
func TestMigrationsOracleCaseBeforeAnOperatorE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE, CREATE TRIGGER")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_case.up.sql", `CREATE OR REPLACE FUNCTION plu_twocase(a NUMBER) RETURN VARCHAR2 IS r VARCHAR2(10);
BEGIN
  r := CASE WHEN a = 1 THEN 'a' ELSE 'b' END || CASE WHEN a = 2 THEN 'c' ELSE 'd' END;
  RETURN r;
END plu_twocase;
CREATE TABLE after_twocase (id NUMBER);
CREATE TABLE plu_tcc (a NUMBER, s VARCHAR2(10));
CREATE OR REPLACE TRIGGER plu_tcc_bi BEFORE INSERT ON plu_tcc FOR EACH ROW
BEGIN
  :NEW.s := CASE WHEN :NEW.a = 1 THEN 'a' END || CASE WHEN :NEW.a = 1 THEN 'b' END;
END;
CREATE TABLE after_tcc (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_case.down.sql",
		"DROP FUNCTION plu_twocase;\nDROP TABLE after_twocase;\nDROP TABLE plu_tcc;\nDROP TABLE after_tcc;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{
		"AFTER_TCC TABLE VALID", "AFTER_TWOCASE TABLE VALID", "PLU_TCC TABLE VALID", "PLU_TCC_BI TRIGGER VALID",
		"PLU_TWOCASE FUNCTION VALID",
	})
	_, err := account.owner.ExecContext(c.Context(), "INSERT INTO plu_tcc (a) VALUES (1)")
	c.Assert(err, qt.IsNil)
	c.Assert(oracleTexts(c, account.owner, "SELECT plu_twocase(2) || ',' || (SELECT s FROM plu_tcc) FROM dual"), qt.DeepEquals,
		[]string{"bc,ab"})
}
