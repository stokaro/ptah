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

// wordsTable is a table whose columns begin and end are named by words MySQL
// and MariaDB do not reserve.
const wordsTable = "CREATE TABLE t (id int PRIMARY KEY, begin int, end int, note varchar(40));\n"

// writeWordsMigrations writes a migration that creates wordsTable, and a
// second one, run without a transaction, whose up file holds code and then
// creates a table after1, which reads back only when the code ended where it
// should.
func writeWordsMigrations(c *qt.C, code, down string) string {
	c.Helper()
	dir := c.TempDir()
	for file, body := range map[string]string{
		"1700000001_t.up.sql":      wordsTable,
		"1700000001_t.down.sql":    "DROP TABLE t;\n",
		"1700000002_code.up.sql":   "-- +ptah no_transaction\n" + code + "CREATE TABLE after1 (id int);\n",
		"1700000002_code.down.sql": "DROP TABLE after1;\n" + down,
	} {
		c.Assert(os.WriteFile(filepath.Join(dir, file), []byte(body), 0o600), qt.IsNil)
	}
	return dir
}

// handlerRoutines declares a procedure whose handlers run the IF() and
// REPEAT() functions and a CASE expression, after SQLEXCEPTION, NOT FOUND and
// SQLWARNING, and a function whose EXIT handler returns an IF() call.
const handlerRoutines = "CREATE PROCEDURE handled()\n" +
	"BEGIN\n" +
	"  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SELECT IF(1, 2, 3);\n" +
	"  DECLARE CONTINUE HANDLER FOR NOT FOUND SELECT REPEAT('a', 2);\n" +
	"  DECLARE CONTINUE HANDLER FOR SQLWARNING SELECT CASE WHEN 1 THEN REPEAT('x', 2) END;\n" +
	"  INSERT INTO t (id, note) VALUES (1, 'handled');\n" +
	"END;\n" +
	"CREATE FUNCTION guarded() RETURNS INT DETERMINISTIC\n" +
	"BEGIN\n" +
	"  DECLARE EXIT HANDLER FOR SQLEXCEPTION RETURN IF(@x, 1, 0);\n" +
	"  RETURN 1;\n" +
	"END;\n"

// TestHandlerStatementsCallingIfAndRepeatE2E creates handlerRoutines through
// schema apply and through a migration file, on MySQL and MariaDB, and runs
// both routines. Read as a condition name, a handler's SELECT or RETURN leaves
// the IF() or REPEAT() call after it to open a block that no END closes, and
// schema apply refuses the file as an unterminated routine body.
func TestHandlerStatementsCallingIfAndRepeatE2E(t *testing.T) {
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			applied, appliedURL := scratch.database(c, "handler_apply")
			migrated, migratedURL := scratch.database(c, "handler_up")
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(wordsTable+handlerRoutines), 0o600), qt.IsNil)
			dir := writeWordsMigrations(c, handlerRoutines, "DROP FUNCTION guarded;\nDROP PROCEDURE handled;\n")

			runPtahNative(c, "schema", "apply", "--db-url", appliedURL, "--schema-file", file, "--auto-approve")
			up := runPtahIn(c, "migrations", "up", "--db-url", migratedURL, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			for _, database := range []string{applied, migrated} {
				conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, database))
				c.Assert(err, qt.IsNil)
				_, err = conn.ExecContext(c.Context(), "CALL handled()")
				c.Assert(err, qt.IsNil)
				var guarded int
				c.Assert(conn.QueryRowContext(c.Context(), "SELECT guarded()").Scan(&guarded), qt.IsNil)
				c.Assert(readTriggerNotes(c, conn), qt.DeepEquals, []string{"handled"})
				c.Assert(guarded, qt.Equals, 1)
				c.Assert(conn.Close(), qt.IsNil)
			}
		})
	}
}

// plainBodiesNamingBegin declares a procedure, a function, a trigger and an
// event whose bodies are each one plain statement naming the column begin.
const plainBodiesNamingBegin = "CREATE PROCEDURE p3() DELETE FROM t WHERE begin < 0;\n" +
	"CREATE FUNCTION f1() RETURNS INT DETERMINISTIC RETURN (SELECT begin FROM t LIMIT 1);\n" +
	"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.note = NEW.begin;\n" +
	"CREATE EVENT e1 ON SCHEDULE EVERY 1 DAY DISABLE DO DELETE FROM t WHERE begin < 0;\n"

// TestMigrationsUpEndsPlainBodiesNamingBeginE2E runs a migration that holds
// plainBodiesNamingBegin and a table after it, on MySQL and MariaDB. Opened as
// a block at the column begin, each body takes the statements after it, and
// the server refuses them as one statement with Error 1064
// (stokaro/ptah#7280).
func TestMigrationsUpEndsPlainBodiesNamingBeginE2E(t *testing.T) {
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			name, target := scratch.database(c, "plain_begin")
			dir := writeWordsMigrations(c, plainBodiesNamingBegin,
				"DROP EVENT e1;\nDROP TRIGGER tr;\nDROP FUNCTION f1;\nDROP PROCEDURE p3;\n")

			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			for _, statement := range []string{"INSERT INTO t (id, begin) VALUES (1, 7)", "CALL p3()", "INSERT INTO after1 VALUES (1)"} {
				_, err = conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			var first, events int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT f1()").Scan(&first), qt.IsNil)
			c.Assert(conn.QueryRowContext(c.Context(),
				"SELECT COUNT(*) FROM information_schema.EVENTS WHERE EVENT_SCHEMA = DATABASE() AND EVENT_NAME = 'e1'").Scan(&events), qt.IsNil)

			c.Assert(readTriggerNotes(c, conn), qt.DeepEquals, []string{"7"})
			c.Assert([]int{first, events}, qt.DeepEquals, []int{7, 1})
		})
	}
}

// TestMigrationsUpEndsADefinerViewE2E runs a migration that creates a view
// with a DEFINER clause, and a table after it. The MariaDB view's query names
// a column function and calls IF(). Read as an account word, the VIEW leaves
// function to open a routine's header and IF to open its body, the view takes
// the statements after it, and the server refuses them as one statement.
// MySQL 26.10 refuses function as a column name with Error 1064, so its view
// names the columns event and begin instead, a control: an event's header
// opens nothing before its DO.
func TestMigrationsUpEndsADefinerViewE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
		view   string
	}{
		{
			name:   "MySQL",
			engine: dbtarget.MySQLAdmin,
			view:   "CREATE DEFINER=`root`@`%` VIEW v AS SELECT id AS event, begin AS b, IF(id > 1, 'b', 'a') AS k FROM t;\n",
		},
		{
			name:   "MariaDB",
			engine: dbtarget.MariaDBAdmin,
			view:   "CREATE DEFINER=`root`@`%` VIEW v AS SELECT id AS function, count(*) AS n, IF(id > 1, 'b', 'a') AS k FROM t GROUP BY id;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			name, target := scratch.database(c, "definer_view")
			dir := writeWordsMigrations(c, test.view, "DROP VIEW v;\n")

			up := runPtahIn(c, "migrations", "up", "--db-url", target, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, name))
			c.Assert(err, qt.IsNil)
			defer func() { c.Check(conn.Close(), qt.IsNil) }()
			for _, statement := range []string{"INSERT INTO t (id, begin) VALUES (2, 5)", "INSERT INTO after1 VALUES (1)"} {
				_, err = conn.ExecContext(c.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
			}
			var k string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT k FROM v").Scan(&k), qt.IsNil)

			c.Assert(k, qt.Equals, "b")
		})
	}
}

// blocksNamingBeginAndEnd declares two procedures whose BEGIN blocks name the
// columns begin and end, a trigger whose block reads NEW.begin, and a
// procedure whose REPEAT ends after an UNTIL holding a CASE expression, whose
// END stands where no statement starts.
const blocksNamingBeginAndEnd = "CREATE PROCEDURE countdown(INOUT n INT)\n" +
	"BEGIN\n" +
	"  REPEAT\n" +
	"    SET n = n - 1;\n" +
	"  UNTIL CASE WHEN n > 0 THEN 0 ELSE 1 END = 1 END REPEAT;\n" +
	"END;\n" +
	"CREATE PROCEDURE latest(OUT b INT)\n" +
	"BEGIN\n" +
	"  SELECT begin INTO b FROM t ORDER BY id DESC LIMIT 1;\n" +
	"END;\n" +
	"CREATE PROCEDURE finish()\n" +
	"BEGIN\n" +
	"  DECLARE x INT;\n" +
	"  SET x = (SELECT end FROM t ORDER BY id LIMIT 1);\n" +
	"  UPDATE t SET note = CONCAT('end ', x);\n" +
	"END;\n" +
	"CREATE TRIGGER copy_begin BEFORE INSERT ON t FOR EACH ROW\n" +
	"BEGIN\n" +
	"  SET NEW.end = NEW.begin + 1;\n" +
	"END;\n"

// TestBlocksNamingBeginAndEndE2E creates blocksNamingBeginAndEnd and the
// procedure of plainBodiesNamingBegin through schema apply and through a
// migration file, on MySQL and MariaDB, and runs them. Counted as block words,
// the column begin opens a block no END closes and the column end closes the
// routine early: migrations up sends the server a statement it refuses, and
// schema apply refuses the file as an unterminated routine body
// (stokaro/ptah#7282, stokaro/ptah#7280).
func TestBlocksNamingBeginAndEndE2E(t *testing.T) {
	const plain = "CREATE PROCEDURE p3() DELETE FROM t WHERE begin < 0;\n"
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			applied, appliedURL := scratch.database(c, "words_apply")
			migrated, migratedURL := scratch.database(c, "words_up")
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(wordsTable+blocksNamingBeginAndEnd+plain), 0o600), qt.IsNil)
			dir := writeWordsMigrations(c, blocksNamingBeginAndEnd+plain,
				"DROP PROCEDURE p3;\nDROP TRIGGER copy_begin;\nDROP PROCEDURE finish;\nDROP PROCEDURE latest;\nDROP PROCEDURE countdown;\n")

			runPtahNative(c, "schema", "apply", "--db-url", appliedURL, "--schema-file", file, "--auto-approve")
			up := runPtahIn(c, "migrations", "up", "--db-url", migratedURL, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			for _, database := range []string{applied, migrated} {
				conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, database))
				c.Assert(err, qt.IsNil)
				for _, statement := range []string{"INSERT INTO t (id, begin) VALUES (1, 4), (2, -1)", "CALL p3()", "CALL finish()"} {
					_, err = conn.ExecContext(c.Context(), statement)
					c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
				}
				// @b is a session variable, so the CALL and the SELECT share a
				// connection.
				session, err := conn.Conn(c.Context())
				c.Assert(err, qt.IsNil)
				_, err = session.ExecContext(c.Context(), "CALL latest(@b)")
				c.Assert(err, qt.IsNil)
				_, err = session.ExecContext(c.Context(), "SET @n = 3")
				c.Assert(err, qt.IsNil)
				_, err = session.ExecContext(c.Context(), "CALL countdown(@n)")
				c.Assert(err, qt.IsNil)
				var latest, counted int
				c.Assert(session.QueryRowContext(c.Context(), "SELECT @b, @n").Scan(&latest, &counted), qt.IsNil)
				c.Assert(session.Close(), qt.IsNil)
				c.Assert(readTriggerNotes(c, conn), qt.DeepEquals, []string{"end 5"})
				c.Assert(latest, qt.Equals, 4)
				c.Assert(counted, qt.Equals, 0)
				c.Assert(conn.Close(), qt.IsNil)
			}
		})
	}
}

// namedWordBodies declares a table whose columns are named until and end, and
// one routine for each word a body holds as a name: a CASE expression after
// another one and a comma, a column named end inside a CASE expression, a
// column named until before one named end, user variables named case, loop
// and while, a backquoted body label, and DEFINER hosts written with dots.
const namedWordBodies = "CREATE TABLE marks (id int PRIMARY KEY, until int, end int);\n" +
	"CREATE PROCEDURE two_cases(OUT r VARCHAR(40))\n" +
	"BEGIN\n" +
	"  SELECT CONCAT(CASE WHEN id > 0 THEN 'a' END, CASE WHEN id > 5 THEN IF(id > 9, 'x', 'y') ELSE 'z' END) INTO r FROM t WHERE id = 1;\n" +
	"  SET r = CONCAT(r, '!');\n" +
	"END;\n" +
	"CREATE PROCEDURE ended(OUT r VARCHAR(40))\n" +
	"BEGIN\n" +
	"  SELECT CASE WHEN t.end < 0 THEN 'past' ELSE 'future' END INTO r FROM t WHERE id = 1;\n" +
	"  SELECT CONCAT(r, CASE WHEN end > 0 THEN '+' ELSE '-' END) INTO r FROM t WHERE id = 1;\n" +
	"END;\n" +
	"CREATE PROCEDURE untils(OUT r INT)\n" +
	"BEGIN\n" +
	"  SELECT until INTO r FROM marks ORDER BY end LIMIT 1;\n" +
	"  SET r = r + 1;\n" +
	"END;\n" +
	"CREATE PROCEDURE variables(OUT r INT)\n" +
	"BEGIN\n" +
	"  SET @case = 1;\n" +
	"  SET @loop = 2;\n" +
	"  SET @while = @case + @loop;\n" +
	"  SELECT @while INTO r;\n" +
	"END;\n" +
	"CREATE PROCEDURE labeled(OUT r INT)\n" +
	"`body`: BEGIN\n" +
	"  SET r = 1;\n" +
	"  SET r = r + 1;\n" +
	"END `body`;\n" +
	"CREATE DEFINER=root@db.example.com PROCEDURE hosted(OUT r INT) SQL SECURITY INVOKER\n" +
	"BEGIN\n" +
	"  SET r = 3;\n" +
	"  SET r = r + 4;\n" +
	"END;\n" +
	"CREATE DEFINER=root@127.0.0.1 PROCEDURE addressed(OUT r INT) SQL SECURITY INVOKER\n" +
	"BEGIN\n" +
	"  SET r = 5;\n" +
	"  SET r = r + 4;\n" +
	"END;\n"

// namedEvent is an event altered under a backquoted name. Schema files hold no
// event, so only a migration creates it.
const namedEvent = "CREATE EVENT `swept` ON SCHEDULE EVERY 1 DAY DISABLE DO SELECT 1;\n" +
	"ALTER EVENT `swept` DO BEGIN DELETE FROM marks WHERE id = 9; DELETE FROM marks WHERE id = 8; END;\n"

// TestBodiesHoldingWordsAsNamesE2E creates namedWordBodies through schema
// apply and through a migration file, and namedEvent through the migration,
// on MySQL and MariaDB, calls each procedure and reads the event's body back. Read by spelling alone, each name
// ends its routine at a semicolon inside the body, so the server refuses the
// fragment, or leaves a block open that takes the statements after the routine
// into it (stokaro/ptah#7286).
func TestBodiesHoldingWordsAsNamesE2E(t *testing.T) {
	for _, engine := range singleStatementTriggerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.engine)
			applied, appliedURL := scratch.database(c, "names_apply")
			migrated, migratedURL := scratch.database(c, "names_up")
			file := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(file, []byte(wordsTable+namedWordBodies), 0o600), qt.IsNil)
			dir := writeWordsMigrations(c, namedWordBodies+namedEvent,
				"DROP EVENT swept;\nDROP PROCEDURE addressed;\nDROP PROCEDURE hosted;\nDROP PROCEDURE labeled;\n"+
					"DROP PROCEDURE variables;\nDROP PROCEDURE untils;\nDROP PROCEDURE ended;\nDROP PROCEDURE two_cases;\nDROP TABLE marks;\n")

			runPtahNative(c, "schema", "apply", "--db-url", appliedURL, "--schema-file", file, "--auto-approve")
			up := runPtahIn(c, "migrations", "up", "--db-url", migratedURL, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			for _, database := range []string{applied, migrated} {
				conn, err := sql.Open("mysql", mySQLDSNForDatabase(c, scratch.adminDSN, database))
				c.Assert(err, qt.IsNil)
				for _, statement := range []string{"INSERT INTO t (id, begin, end) VALUES (1, 4, -3)", "INSERT INTO marks VALUES (1, 10, 2), (2, 20, 1)"} {
					_, err = conn.ExecContext(c.Context(), statement)
					c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
				}
				// The OUT parameters are session variables, so the CALLs and
				// the SELECT share a connection.
				session, err := conn.Conn(c.Context())
				c.Assert(err, qt.IsNil)
				for _, call := range []string{
					"CALL two_cases(@cases)", "CALL ended(@ended)", "CALL untils(@until)", "CALL variables(@variables)",
					"CALL labeled(@labeled)", "CALL hosted(@hosted)", "CALL addressed(@addressed)",
				} {
					_, err = session.ExecContext(c.Context(), call)
					c.Assert(err, qt.IsNil, qt.Commentf("%s", call))
				}
				var cases, ended string
				var until, variables, labeled, hosted, addressed int
				c.Assert(session.QueryRowContext(c.Context(), "SELECT @cases, @ended, @until, @variables, @labeled, @hosted, @addressed").
					Scan(&cases, &ended, &until, &variables, &labeled, &hosted, &addressed), qt.IsNil)
				c.Assert(session.Close(), qt.IsNil)
				c.Assert(conn.Close(), qt.IsNil)

				c.Assert([]string{cases, ended}, qt.DeepEquals, []string{"az!", "past-"})
				c.Assert([]int{until, variables, labeled, hosted, addressed}, qt.DeepEquals, []int{21, 3, 2, 7, 9})
			}
			var event string
			c.Assert(scratch.admin.QueryRowContext(c.Context(),
				"SELECT EVENT_DEFINITION FROM information_schema.EVENTS WHERE EVENT_SCHEMA = ? AND EVENT_NAME = 'swept'", migrated).Scan(&event), qt.IsNil)

			c.Assert(event, qt.Equals, "BEGIN DELETE FROM marks WHERE id = 9; DELETE FROM marks WHERE id = 8; END")
		})
	}
}
