//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// parenthesizedIfConditionFile declares a procedure whose IF conditions start
// with a parenthesis, a subquery and a parenthesized term, and a function that
// adds an IF() call to a CASE expression.
const parenthesizedIfConditionFile = "CREATE TABLE t (id int PRIMARY KEY, note varchar(40));\n" +
	"CREATE PROCEDURE mark(IN a INT, IN b INT)\n" +
	"BEGIN\n" +
	"  IF (SELECT COUNT(*) FROM t) > 0 THEN\n" +
	"    UPDATE t SET note = 'seen';\n" +
	"  END IF;\n" +
	"  IF (a) OR (b) THEN\n" +
	"    INSERT INTO t (id, note) VALUES (100 + a + b, IF(a > b, 'a', 'b'));\n" +
	"  END IF;\n" +
	"END;\n" +
	"CREATE FUNCTION pick(a INT, b INT) RETURNS INT DETERMINISTIC\n" +
	"BEGIN\n" +
	"  DECLARE x INT;\n" +
	"  SET x = IF(a > 0, 1, 2) + CASE WHEN b > 0 THEN 10 ELSE 20 END;\n" +
	"  RETURN x;\n" +
	"END;\n"

// TestSchemaApplyCreatesRoutinesWithParenthesizedIfConditionsE2E applies
// parenthesizedIfConditionFile to MySQL and MariaDB, runs both routines, and
// plans nothing on a second apply. Read by the parenthesis after IF and the
// THEN after its match, both conditions are the IF() function, END IF closes
// a block that is not open, and the file is refused with "unsupported SQL
// statement" (stokaro/ptah#7262).
func TestSchemaApplyCreatesRoutinesWithParenthesizedIfConditionsE2E(t *testing.T) {
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, target := scratch.database(c, "if_condition")
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(parenthesizedIfConditionFile), 0o600), qt.IsNil)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			for _, statement := range []string{"CALL mark(2, 0)", "INSERT INTO t VALUES (1, 'x')", "CALL mark(0, 3)"} {
				_, err = conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			var picked, otherwise int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT pick(1, 0), pick(0, 1)").Scan(&picked, &otherwise), qt.IsNil)

			c.Assert(readTriggerNotes(c, conn), qt.DeepEquals, []string{"seen", "seen", "b"})
			c.Assert([]int{picked, otherwise}, qt.DeepEquals, []int{21, 12})
			c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run"),
				qt.Contains, "Schema is synced")
		})
	}
}

// forLoopProcedure is a MariaDB procedure whose body runs a FOR loop.
const forLoopProcedure = "CREATE PROCEDURE fill(IN n INT)\n" +
	"BEGIN\n" +
	"  FOR i IN 1 .. n DO\n" +
	"    INSERT INTO t (id, note) VALUES (i, REPEAT('x', i));\n" +
	"  END FOR;\n" +
	"END"

// TestMariaDBForLoopProcedureE2E creates forLoopProcedure on MariaDB through
// schema apply and through a migration file, and runs it. Read as an END that
// closes a block, the END FOR ends the procedure's BEGIN: the schema file is
// refused with "unsupported SQL statement: END", and migrations up refuses
// the END left over as a statement that "controls transaction state"
// (stokaro/ptah#7264).
func TestMariaDBForLoopProcedureE2E(t *testing.T) {
	c := qt.New(t)
	scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
	table := "CREATE TABLE t (id int PRIMARY KEY, note varchar(40));\n"
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(table+forLoopProcedure+";\n"), 0o600), qt.IsNil)
	dir := c.TempDir()
	for name, body := range map[string]string{
		"1700000001_t.up.sql":      table,
		"1700000001_t.down.sql":    "DROP TABLE t;\n",
		"1700000002_fill.up.sql":   "-- +ptah no_transaction\n" + forLoopProcedure + ";\n",
		"1700000002_fill.down.sql": "DROP PROCEDURE fill;\n",
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600), qt.IsNil)
	}
	applied, appliedURL := scratch.database(c, "for_apply")
	migrated, migratedURL := scratch.database(c, "for_up")

	runPtahNative(c, "schema", "apply", "--db-url", appliedURL, "--schema-file", file, "--auto-approve")
	up := runPtahIn(c, "migrations", "up", "--db-url", migratedURL, "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	for _, database := range []string{applied, migrated} {
		conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, database))
		c.Assert(err, qt.IsNil)
		_, err = conn.ExecContext(c.Context(), "CALL fill(3)")
		c.Assert(err, qt.IsNil)
		c.Assert(readTriggerNotes(c, conn), qt.DeepEquals, []string{"x", "xx", "xxx"})
		c.Assert(conn.Close(), qt.IsNil)
	}
	c.Assert(runPtahNative(c, "schema", "apply", "--db-url", appliedURL, "--schema-file", file, "--dry-run"),
		qt.Contains, "Schema is synced")
}
