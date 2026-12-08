//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// routineInlineWordsFile declares a function and two procedures whose bodies
// hold an IF or a REPEAT that opens no block: the REPEAT() function, and the IF
// EXISTS and IF NOT EXISTS guards of a temporary table, beside an IF statement
// whose condition is an EXISTS subquery and a REPEAT statement.
const routineInlineWordsFile = "CREATE TABLE t (id INT PRIMARY KEY, note VARCHAR(40));\n" +
	"CREATE FUNCTION pad3(s VARCHAR(10)) RETURNS VARCHAR(40) DETERMINISTIC\n" +
	"BEGIN\n" +
	"  DECLARE r VARCHAR(40);\n" +
	"  SET r = CONCAT(s, REPEAT('x', 3));\n" +
	"  RETURN r;\n" +
	"END;\n" +
	"CREATE PROCEDURE fill(IN n INT)\n" +
	"BEGIN\n" +
	"  INSERT INTO t (id, note) VALUES (n, REPEAT('y', 3));\n" +
	"END;\n" +
	"CREATE PROCEDURE scratch(IN n INT)\n" +
	"BEGIN\n" +
	"  DECLARE i INT DEFAULT 0;\n" +
	"  DROP TEMPORARY TABLE IF EXISTS tmp;\n" +
	"  CREATE TEMPORARY TABLE IF NOT EXISTS tmp (id INT);\n" +
	"  IF NOT EXISTS (SELECT 1 FROM tmp) THEN\n" +
	"    REPEAT\n" +
	"      SET i = i + 1;\n" +
	"      INSERT INTO tmp VALUES (i);\n" +
	"    UNTIL i >= n END REPEAT;\n" +
	"  END IF;\n" +
	"  INSERT INTO t (id, note) VALUES (100 + n, (SELECT CONCAT('rows ', COUNT(*)) FROM tmp));\n" +
	"END;\n"

// TestSchemaApplyCreatesRoutinesWithInlineIfAndRepeatE2E applies
// routineInlineWordsFile to MySQL and MariaDB, runs each routine, and plans
// nothing on a second apply. Counted as blocks, the REPEAT() call and the IF
// EXISTS guard are never closed, and the file is refused with "unterminated
// CREATE routine body" (stokaro/ptah#7254, stokaro/ptah#7255).
func TestSchemaApplyCreatesRoutinesWithInlineIfAndRepeatE2E(t *testing.T) {
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, target := scratch.database(c, "routine_inline_words")
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(routineInlineWordsFile), 0o600), qt.IsNil)

			runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve")
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			var padded string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT pad3('a')").Scan(&padded), qt.IsNil)
			_, err = conn.ExecContext(c.Context(), "CALL fill(1)")
			c.Assert(err, qt.IsNil)
			_, err = conn.ExecContext(c.Context(), "CALL scratch(3)")
			c.Assert(err, qt.IsNil)

			c.Assert(padded, qt.Equals, "axxx")
			c.Assert(readTriggerNotes(c, conn), qt.DeepEquals, []string{"yyy", "rows 3"})
			c.Assert(runPtahNative(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--dry-run"),
				qt.Contains, "Schema is synced")
		})
	}
}
