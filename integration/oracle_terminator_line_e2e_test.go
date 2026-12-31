//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsOracleTerminatorLineE2E applies a migration written for
// SQL*Plus: a procedure, a package, its body and a trigger, each followed by a
// line holding only `/`, and a package and its body written without one. The
// line ends the block before it and reaches no server: sent as a statement, it
// answers ORA-00900 after the procedure is created and leaves the migration
// dirty. Without the line, the package body ends at the END of the package,
// not at the END of its subprogram, and the table after it is a statement of
// its own. Applied whole, every unit is VALID, the trigger fires, and the down
// migration, written the same way, removes them.
func TestMigrationsOracleTerminatorLineE2E(t *testing.T) {
	c := qt.New(t)
	account := newOracleRoutineAccountWithPrivileges(c, "CREATE PROCEDURE, CREATE TRIGGER")
	dir := c.TempDir()
	writeRoutineMigration(c, dir, "1700000000_units.up.sql", `CREATE TABLE slash_t (id NUMBER PRIMARY KEY, v NUMBER);

CREATE OR REPLACE PROCEDURE slash_p AS
BEGIN
  NULL;
END;
/

CREATE OR REPLACE PACKAGE slash_pkg AS
  PROCEDURE run;
  FUNCTION twice(n NUMBER) RETURN NUMBER;
END slash_pkg;
/

CREATE OR REPLACE PACKAGE BODY slash_pkg AS
  PROCEDURE run IS
  BEGIN
    NULL;
  END run;
  FUNCTION twice(n NUMBER) RETURN NUMBER IS
  BEGIN
    RETURN n * 2;
  END twice;
END slash_pkg;
/

CREATE OR REPLACE PACKAGE slash_two AS
  FUNCTION one RETURN NUMBER;
END slash_two;
CREATE OR REPLACE PACKAGE BODY slash_two AS
  FUNCTION one RETURN NUMBER IS
  BEGIN
    RETURN 1;
  END one;
END slash_two;
CREATE TABLE slash_u (id NUMBER);

CREATE OR REPLACE TRIGGER slash_trg BEFORE INSERT ON slash_t FOR EACH ROW
BEGIN
  :new.v := slash_pkg.twice(:new.id) + slash_two.one;
END;
/
`)
	writeRoutineMigration(c, dir, "1700000000_units.down.sql", "DROP TRIGGER slash_trg;\n/\nDROP PACKAGE slash_pkg;\n/\n"+
		"DROP PACKAGE slash_two;\nDROP TABLE slash_u;\nDROP PROCEDURE slash_p;\nDROP TABLE slash_t;\n")
	options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

	up := clirun.Run(c, clirun.Ptah, options, "migrations", "up", "--db-url", account.url, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(oracleSlashUnits(c, account.owner), qt.DeepEquals, []string{
		"SLASH_P PROCEDURE VALID", "SLASH_PKG PACKAGE BODY VALID", "SLASH_PKG PACKAGE VALID", "SLASH_TRG TRIGGER VALID",
		"SLASH_TWO PACKAGE BODY VALID", "SLASH_TWO PACKAGE VALID", "SLASH_U TABLE VALID",
	})
	_, err := account.owner.ExecContext(c.Context(), "INSERT INTO slash_t (id) VALUES (21)")
	c.Assert(err, qt.IsNil)
	var v int
	c.Assert(account.owner.QueryRowContext(c.Context(), "SELECT v FROM slash_t WHERE id = 21").Scan(&v), qt.IsNil)
	c.Assert(v, qt.Equals, 43)

	down := clirun.Run(c, clirun.Ptah, options, "migrations", "down", "--db-url", account.url,
		"--migrations-dir", dir, "--limit", "1", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	c.Assert(oracleSlashUnits(c, account.owner), qt.IsNil)
}

// oracleSlashUnits is each procedure, package, package body and trigger the
// session's account owns, and the table SLASH_U, as its name, its type and its
// status, in order.
func oracleSlashUnits(c *qt.C, owner *sql.DB) []string {
	c.Helper()
	rows, err := owner.QueryContext(c.Context(), "SELECT object_name || ' ' || object_type || ' ' || status FROM user_objects "+
		"WHERE object_type IN ('PROCEDURE', 'PACKAGE', 'PACKAGE BODY', 'TRIGGER') OR object_name = 'SLASH_U' ORDER BY 1")
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var units []string
	for rows.Next() {
		var unit string
		c.Assert(rows.Scan(&unit), qt.IsNil)
		units = append(units, unit)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return units
}
