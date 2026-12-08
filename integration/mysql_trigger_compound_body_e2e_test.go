//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// compoundTriggerBodyStatement is a trigger body holding every compound
// statement a MySQL-family trigger runs: a labeled block, IF with ELSEIF, a
// CASE statement, a labeled LOOP, WHILE, REPEAT and a labeled nested block,
// beside the IF() and REPEAT() functions and a CASE expression.
const compoundTriggerBodyStatement = "body: BEGIN\n" +
	"  DECLARE i INT DEFAULT 0;\n" +
	"  IF NEW.a > 1 THEN\n" +
	"    SET NEW.note = 'big';\n" +
	"  ELSEIF NEW.a = 1 THEN\n" +
	"    SET NEW.note = 'one';\n" +
	"  ELSE\n" +
	"    SET NEW.note = IF(NEW.a IS NULL, 'none', 'small');\n" +
	"  END IF;\n" +
	"  CASE NEW.a WHEN 0 THEN SET NEW.note = CONCAT(NEW.note, '!'); ELSE SET NEW.note = NEW.note; END CASE;\n" +
	"  counter: LOOP\n" +
	"    SET i = i + 1;\n" +
	"    IF i >= 2 THEN LEAVE counter; END IF;\n" +
	"  END LOOP counter;\n" +
	"  WHILE i < 4 DO\n" +
	"    SET i = i + 1;\n" +
	"  END WHILE;\n" +
	"  REPEAT\n" +
	"    SET i = i + 1;\n" +
	"  UNTIL i >= 5 END REPEAT;\n" +
	"  inner_block: BEGIN\n" +
	"    SET NEW.note = CONCAT(NEW.note, REPEAT('.', CASE WHEN i > 4 THEN 1 ELSE 0 END));\n" +
	"  END inner_block;\n" +
	"END body"

// compoundTriggerFile declares a table and the trigger, and a second trigger
// after it, so a body cut short would also take the statement after it.
const compoundTriggerFile = "CREATE TABLE t (id INT PRIMARY KEY, a INT, note VARCHAR(40));\n" +
	"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW\n" + compoundTriggerBodyStatement + ";\n" +
	"CREATE TRIGGER t_bu BEFORE UPDATE ON t FOR EACH ROW BEGIN\n" +
	"  IF NEW.a <> OLD.a THEN SET NEW.note = 'changed'; END IF;\n" +
	"END;\n"

// TestSchemaApplyCreatesACompoundTriggerBodyE2E applies a schema file whose
// trigger body holds END IF, END CASE, END LOOP, END WHILE, END REPEAT and
// labeled blocks to MySQL and MariaDB. The server stores the whole body, the
// trigger runs every branch of it on an insert, and a second apply plans
// nothing. A reader that ends the body at the first END refuses the file
// with "unsupported SQL statement: IF" (stokaro/ptah#7247).
func TestSchemaApplyCreatesACompoundTriggerBodyE2E(t *testing.T) {
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, target := scratch.database(c, "trigger_compound")
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(compoundTriggerFile), 0o600), qt.IsNil)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			var stored string
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT ACTION_STATEMENT FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = ? AND TRIGGER_NAME = 't_bi'",
				name).Scan(&stored), qt.IsNil)
			_, err = conn.ExecContext(c.Context(), "INSERT INTO t (id, a) VALUES (1, 0), (2, 5)")
			c.Assert(err, qt.IsNil)
			_, err = conn.ExecContext(c.Context(), "UPDATE t SET a = 6 WHERE id = 2")
			c.Assert(err, qt.IsNil)
			notes := readTriggerNotes(c, conn)

			c.Assert(stored, qt.Equals, compoundTriggerBodyStatement)
			c.Assert(notes, qt.DeepEquals, []string{"small!.", "changed"})
			c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run"),
				qt.Contains, "Schema is synced")
		})
	}
}

// readTriggerNotes reads the note of every row of t, in id order.
func readTriggerNotes(c *qt.C, conn *sql.DB) []string {
	c.Helper()
	rows, err := conn.QueryContext(c.Context(), "SELECT note FROM t ORDER BY id")
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var notes []string
	for rows.Next() {
		var note string
		c.Assert(rows.Scan(&note), qt.IsNil)
		notes = append(notes, note)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return notes
}
