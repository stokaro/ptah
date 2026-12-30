//go:build integration

package integration_test

import (
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsOracleAlternativeQuotedLiteralE2E applies an INSERT whose
// q'...' literals hold a semicolon and an apostrophe, followed by a table.
// Read as a name and a string, the literal was cut at the semicolon and its
// apostrophe opened a string that took the rest of the file. Applied as Oracle
// reads it, each row holds the literal's text and the table after it exists.
func TestMigrationsOracleAlternativeQuotedLiteralE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_quoting.up.sql", `CREATE TABLE plu_notes (n NUMBER, body VARCHAR2(100));
INSERT INTO plu_notes (n, body) VALUES (1, q'[it's END; x]');
INSERT INTO plu_notes (n, body) VALUES (2, nq'#a; b'#');
CREATE TABLE after_notes (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_quoting.down.sql", "DROP TABLE plu_notes;\nDROP TABLE after_notes;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oracleTexts(c, account.owner, "SELECT body FROM plu_notes ORDER BY n"), qt.DeepEquals, []string{"it's END; x", "a; b'"})
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{"AFTER_NOTES TABLE VALID", "PLU_NOTES TABLE VALID"})
}

// TestMigrationsOracleInquiryDirectiveE2E applies a function that returns
// the inquiry directive $$PLSQL_UNIT, ended by a `/` line, and a package body
// whose $ERROR message names it, each followed by a table. Read as a dollar
// quote, $$ took everything up to the next $$ into one string, and the units
// and tables reached the server as one statement. Applied as Oracle reads it,
// every object is VALID and the function returns its own name.
func TestMigrationsOracleInquiryDirectiveE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_inquiry.up.sql", `CREATE OR REPLACE FUNCTION plu_unit RETURN VARCHAR2 IS
BEGIN
  RETURN $$PLSQL_UNIT;
END;
/
CREATE TABLE after_unit (id NUMBER);
CREATE OR REPLACE PACKAGE plu_epk AS
  FUNCTION f RETURN NUMBER;
END plu_epk;
CREATE OR REPLACE PACKAGE BODY plu_epk AS
  $IF DBMS_DB_VERSION.VER_LE_11 $THEN $ERROR 'too old: ' || $$PLSQL_UNIT $END $END
  FUNCTION f RETURN NUMBER IS BEGIN RETURN 5; END;
END plu_epk;
CREATE TABLE after_epk (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_inquiry.down.sql",
		"DROP FUNCTION plu_unit;\nDROP PACKAGE plu_epk;\nDROP TABLE after_unit;\nDROP TABLE after_epk;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{
		"AFTER_EPK TABLE VALID", "AFTER_UNIT TABLE VALID", "PLU_EPK PACKAGE BODY VALID", "PLU_EPK PACKAGE VALID",
		"PLU_UNIT FUNCTION VALID",
	})
	c.Assert(oracleTexts(c, account.owner, "SELECT plu_unit || ',' || plu_epk.f FROM dual"), qt.DeepEquals, []string{"PLU_UNIT,5"})
}
