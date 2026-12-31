//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsOraclePLSQLUnitShapesE2E applies, with no `/` line, the
// PL/SQL shapes whose IS, AS, BEFORE or END is not what it first looks like,
// each followed by a table: a call spec in a package body and a standalone
// one, a package whose specification and body hold forward declarations,
// RESULT_CACHE and PIPELINED functions, a PRAGMA, a CAST and an IS NULL in
// parameter defaults and a conditional compilation directive, a constructor
// returning SELF AS RESULT, an EDITIONABLE compound trigger, a NONEDITIONABLE
// procedure and a package written as DBMS_METADATA.GET_DDL writes one. A unit
// cut too late takes the table after it into its own text: Oracle compiles
// the unit INVALID, reports it created, and the table does not exist. Applied
// whole, every unit is VALID, every table exists, and the units run; the down
// migration removes them.
func TestMigrationsOraclePLSQLUnitShapesE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE, CREATE TRIGGER, CREATE TYPE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_shapes.up.sql", strings.ReplaceAll(`CREATE TABLE plu_t (id NUMBER PRIMARY KEY);
CREATE TABLE plu_log (id NUMBER, n NUMBER);
CREATE TYPE plu_nums AS TABLE OF NUMBER;
CREATE OR REPLACE PACKAGE pj AS
  FUNCTION jf RETURN NUMBER;
  PROCEDURE b;
END pj;
CREATE OR REPLACE PACKAGE BODY pj AS FUNCTION jf RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int'; PROCEDURE b IS BEGIN NULL; END; END pj;
CREATE TABLE after_callspec (id NUMBER);
CREATE OR REPLACE FUNCTION plu_jf RETURN NUMBER AS LANGUAGE JAVA NAME 'X.f() return int';
CREATE TABLE after_java (id NUMBER);
CREATE OR REPLACE PACKAGE plu_pd AS
  FUNCTION nums RETURN plu_nums PIPELINED;
  FUNCTION cached(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER RESULT_CACHE;
  FUNCTION flag(b BOOLEAN DEFAULT (SYSDATE IS NULL)) RETURN NUMBER;
  PROCEDURE later;
END plu_pd;
CREATE TABLE after_spec (id NUMBER);
CREATE OR REPLACE PACKAGE BODY plu_pd AS
  PROCEDURE helper;
  FUNCTION nums RETURN plu_nums PIPELINED IS
  BEGIN
    PIPE ROW (1);
    RETURN;
  END;
  FUNCTION cached(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER RESULT_CACHE IS
    PRAGMA AUTONOMOUS_TRANSACTION;
  BEGIN
    RETURN p;
  END;
  FUNCTION flag(b BOOLEAN DEFAULT (SYSDATE IS NULL)) RETURN NUMBER IS
  BEGIN
    RETURN CASE WHEN b THEN 1 ELSE 0 END;
  END;
  FUNCTION viajava RETURN NUMBER AS LANGUAGE JAVA NAME 'X.h() return int';
  PROCEDURE later IS
  BEGIN
    $IF DBMS_DB_VERSION.VERSION >= 21 $THEN helper; $ELSE NULL; $END
  END later;
  PROCEDURE helper IS
  BEGIN
    NULL;
  END helper;
END plu_pd;
CREATE TABLE after_body (id NUMBER);
CREATE OR REPLACE TYPE plu_pt AS OBJECT (n NUMBER, CONSTRUCTOR FUNCTION plu_pt(n NUMBER) RETURN SELF AS RESULT, MEMBER FUNCTION twice RETURN NUMBER);
CREATE OR REPLACE TYPE BODY plu_pt AS
  CONSTRUCTOR FUNCTION plu_pt(n NUMBER) RETURN SELF AS RESULT AS
  BEGIN
    SELF.n := n;
    RETURN;
  END;
  MEMBER FUNCTION twice RETURN NUMBER IS
  BEGIN
    RETURN n * 2;
  END;
END;
CREATE TABLE after_type (id NUMBER);
CREATE OR REPLACE EDITIONABLE TRIGGER plu_trg FOR INSERT ON plu_t COMPOUND TRIGGER
  n NUMBER := 0;
  BEFORE STATEMENT IS
  BEGIN
    n := 0;
  END BEFORE STATEMENT;
  AFTER EACH ROW IS
  BEGIN
    n := n + 1;
    INSERT INTO plu_log VALUES (:new.id, n);
  END AFTER EACH ROW;
END plu_trg;
CREATE TABLE after_trigger (id NUMBER);
CREATE OR REPLACE NONEDITIONABLE PROCEDURE plu_np AS
BEGIN
  NULL;
END;
CREATE TABLE after_procedure (id NUMBER);

  CREATE OR REPLACE EDITIONABLE PACKAGE "{owner}"."PLU_PK3" AS
  FUNCTION f(p NUMBER) RETURN NUMBER;
  PROCEDURE q;
END plu_pk3;
CREATE OR REPLACE EDITIONABLE PACKAGE BODY "{owner}"."PLU_PK3" IS
  c CONSTANT NUMBER := 1;
  FUNCTION f(p NUMBER) RETURN NUMBER IS
  BEGIN
    RETURN p + c;
  END f;
  PROCEDURE q IS
  BEGIN
    NULL;
  END q;
END plu_pk3;
CREATE TABLE after_get_ddl (id NUMBER);
`, "{owner}", account.name))
	writeRoutineMigration(c, dir, "1700000000_shapes.down.sql", "DROP TRIGGER plu_trg;\nDROP PACKAGE plu_pk3;\nDROP PACKAGE plu_pd;\n"+
		"DROP PACKAGE pj;\nDROP FUNCTION plu_jf;\nDROP PROCEDURE plu_np;\nDROP TYPE plu_pt;\nDROP TYPE plu_nums;\nDROP TABLE plu_log;\n"+
		"DROP TABLE plu_t;\nDROP TABLE after_callspec;\nDROP TABLE after_java;\nDROP TABLE after_spec;\nDROP TABLE after_body;\n"+
		"DROP TABLE after_type;\nDROP TABLE after_trigger;\nDROP TABLE after_procedure;\nDROP TABLE after_get_ddl;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.DeepEquals, []string{
		"AFTER_BODY TABLE VALID", "AFTER_CALLSPEC TABLE VALID", "AFTER_GET_DDL TABLE VALID", "AFTER_JAVA TABLE VALID",
		"AFTER_PROCEDURE TABLE VALID", "AFTER_SPEC TABLE VALID", "AFTER_TRIGGER TABLE VALID", "AFTER_TYPE TABLE VALID",
		"PJ PACKAGE BODY VALID", "PJ PACKAGE VALID", "PLU_JF FUNCTION VALID", "PLU_LOG TABLE VALID", "PLU_NP PROCEDURE VALID",
		"PLU_NUMS TYPE VALID", "PLU_PD PACKAGE BODY VALID", "PLU_PD PACKAGE VALID", "PLU_PK3 PACKAGE BODY VALID",
		"PLU_PK3 PACKAGE VALID", "PLU_PT TYPE BODY VALID", "PLU_PT TYPE VALID", "PLU_T TABLE VALID", "PLU_TRG TRIGGER VALID",
	})
	_, err := account.owner.ExecContext(c.Context(), "INSERT INTO plu_t SELECT level FROM dual CONNECT BY level <= 2")
	c.Assert(err, qt.IsNil)
	c.Assert(oracleTexts(c, account.owner, "SELECT id || ',' || n FROM plu_log ORDER BY id"), qt.DeepEquals, []string{"1,1", "2,2"})
	c.Assert(oracleTexts(c, account.owner, "SELECT plu_pt(4).twice() || ',' || plu_pd.cached() || ',' || plu_pk3.f(2) || ','"+
		" || (SELECT COUNT(*) FROM TABLE(plu_pd.nums)) FROM dual"), qt.DeepEquals, []string{"8,1,3,1"})

	down := clirun.Run(c, clirun.Ptah, options, "migrations", "down", "--db-url", account.url,
		"--migrations-dir", dir, "--limit", "1", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.IsNil)
}

// TestMigrationsOracleRefusesAnUnclosedPLSQLUnitE2E applies a migration whose
// package body has lost its last END. Cut as it is, the body and the table
// after it are one statement, which Oracle compiles INVALID and reports
// created, after the table before it ran. The migration is refused before its
// first statement runs, and the refusal names the unit.
func TestMigrationsOracleRefusesAnUnclosedPLSQLUnitE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_unclosed.up.sql", `CREATE TABLE before_unclosed (id NUMBER);
CREATE OR REPLACE PACKAGE BODY plu_open AS
  PROCEDURE p IS
  BEGIN
    NULL;
  END;
CREATE TABLE after_unclosed (id NUMBER);
`)
	writeRoutineMigration(c, dir, "1700000000_unclosed.down.sql", "DROP TABLE before_unclosed;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(up.Stderr, qt.Contains, "the script ends inside a PL/SQL unit: CREATE OR REPLACE PACKAGE BODY plu_open AS; "+
		"complete the unit and end it with a semicolon, or with a line holding only /")
	c.Assert(oraclePLSQLShapeObjects(c, account.owner), qt.IsNil)
}

// oraclePLSQLShapeObjects is each object the session's account owns whose
// name the PL/SQL shape migrations use, as its name, its type and its status,
// in order.
func oraclePLSQLShapeObjects(c *qt.C, owner *sql.DB) []string {
	c.Helper()
	return oracleTexts(c, owner, "SELECT object_name || ' ' || object_type || ' ' || status FROM user_objects "+
		"WHERE object_name LIKE 'PLU%' OR object_name LIKE 'AFTER%' OR object_name LIKE 'BEFORE%' OR object_name = 'PJ' ORDER BY 1")
}

// oracleTexts is the one text column of each row query returns, in order.
func oracleTexts(c *qt.C, owner *sql.DB, query string) []string {
	c.Helper()
	rows, err := owner.QueryContext(c.Context(), query)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var texts []string
	for rows.Next() {
		var text string
		c.Assert(rows.Scan(&text), qt.IsNil)
		texts = append(texts, text)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return texts
}
