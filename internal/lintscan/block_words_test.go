package lintscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/lintscan"
)

// blockWordStatements are MySQL and MariaDB routines and a trigger, written
// without their semicolons, whose BEGIN blocks name the columns begin and end,
// beside a block that ends a REPEAT after its UNTIL and a CASE expression in
// the middle of a statement, a REPEAT whose UNTIL holds a CASE expression, and
// nested labeled blocks.
var blockWordStatements = []string{
	"CREATE PROCEDURE p2() BEGIN SELECT begin FROM t; END",
	"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.note = NEW.begin; END",
	"CREATE PROCEDURE p6() BEGIN DECLARE x INT; SET x = (SELECT end FROM t LIMIT 1); SET x = x + 1; END",
	"CREATE PROCEDURE p7(IN n INT) BEGIN REPEAT SET n = n - 1; UNTIL n < 1 END REPEAT; SELECT CASE WHEN n > 0 THEN 1 ELSE 2 END; END",
	"CREATE PROCEDURE p8() l1: BEGIN SELECT begin, end FROM t; l2: BEGIN END l2; END l1",
	"CREATE PROCEDURE p9(INOUT n INT) BEGIN REPEAT SET n = n - 1; UNTIL CASE WHEN n > 0 THEN 0 ELSE 1 END = 1 END REPEAT; END",
	"CREATE EVENT e2 ON SCHEDULE EVERY 1 DAY DO BEGIN UPDATE t SET note = begin; END",
	"SELECT 2",
}

// blockWordScript is blockWordStatements as a script.
var blockWordScript = strings.Join(blockWordStatements, ";\n") + ";"

// TestSplitStatementsWithCommentsForDialect_BlockWords ends each body at the END that
// closes its block. Counted wherever they stand, the column begin opens a
// block that no END closes, and the column end closes the routine early
// (stokaro/ptah#7282).
func TestSplitStatementsWithCommentsForDialect_BlockWords(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := sqlutil.SplitStatementsWithCommentsForDialect(blockWordScript, dialect)

			c.Assert(statements, qt.DeepEquals, blockWordStatements)
		})
	}
}

// TestSplit_BlockWords cuts the same script where the migrator does.
func TestSplit_BlockWords(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := lintscan.Split(blockWordScript, lintscan.ForDialect(dialect))

			got := make([]string, 0, len(statements))
			for _, statement := range statements {
				got = append(got, statement.SQL)
			}
			c.Assert(got, qt.DeepEquals, blockWordStatements)
		})
	}
}

// namedWordRoutines are MySQL and MariaDB routines, a trigger and an event,
// written without their semicolons, whose bodies hold a word that a block
// reader reads by its position: a CASE expression after another one and a
// comma, columns named end and until where an operand starts, user and
// system variables named after block words, a backquoted body label, a
// backquoted event name, and a DEFINER host written with dots. MySQL 8.4 and
// MariaDB 11.8 create each one whole and store its body as written.
var namedWordRoutines = []string{
	"CREATE PROCEDURE p() BEGIN SELECT CASE WHEN a THEN 1 END, CASE WHEN b THEN 'x' ELSE 'y' END FROM t; SELECT 2; END",
	"CREATE PROCEDURE p() BEGIN SELECT CASE WHEN a THEN 1 END, CASE WHEN b THEN IF(c, 1, 2) ELSE 0 END FROM t; SELECT 2; END",
	"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN SET NEW.s = CONCAT(CASE WHEN NEW.a THEN 'a' END, CASE WHEN NEW.b THEN 'b' ELSE '' END); SET NEW.n = 1; END",
	"CREATE PROCEDURE p() BEGIN SELECT CASE WHEN t.end < NOW() THEN 'past' ELSE 'future' END AS x FROM t; SELECT 2; END",
	"CREATE PROCEDURE p() BEGIN SELECT CASE WHEN end < NOW() THEN 'past' ELSE 'future' END AS x FROM t; SELECT 2; END",
	"CREATE PROCEDURE p() BEGIN SELECT CASE end WHEN NULL THEN 1 ELSE end END AS x FROM t; SELECT 2; END",
	"CREATE PROCEDURE p() BEGIN SELECT CASE WHEN a = 1 AND end IS NULL THEN (SELECT end FROM t LIMIT 1) END AS x FROM t; SELECT 2; END",
	"CREATE PROCEDURE p() BEGIN SELECT CASE WHEN a THEN `c` ELSE \"y\" END FROM t; SELECT 2; END",
	"CREATE PROCEDURE p() BEGIN SELECT CASE WHEN a THEN \"x\" ELSE `c` END FROM t; SELECT 2; END",
	"CREATE PROCEDURE p() BEGIN SELECT until, end FROM t; SELECT 2; END",
	"CREATE PROCEDURE p() BEGIN SELECT until FROM t ORDER BY end; SELECT 2; END",
	"CREATE PROCEDURE p() BEGIN SET @case = 1; SELECT @case; END",
	"CREATE PROCEDURE p() BEGIN SET @loop = 1; SET @while = 2; END",
	"CREATE PROCEDURE p() IF 1 THEN SET @case = 1; SET @loop = 2; END IF",
	"CREATE PROCEDURE p() BEGIN SET @@session.sql_mode = @@session.sql_mode; SET @'case' = 1; SET @end = 1; SELECT 2; END",
	"CREATE PROCEDURE p() `lbl`: BEGIN SELECT 1; SELECT 2; END `lbl`",
	"ALTER EVENT `e` DO BEGIN DELETE FROM a; DELETE FROM b; END",
	"CREATE DEFINER=root@db.example.com PROCEDURE p() BEGIN SELECT 1; SELECT 2; END",
	"CREATE DEFINER=root@127.0.0.1 PROCEDURE p() BEGIN SELECT 1; SELECT 2; END",
}

// TestSplitStatementsWithCommentsForDialect_NamedWords keeps each of
// namedWordRoutines one statement, apart from the statement after it. Read by
// its spelling alone, each word that names here ends the routine at a
// semicolon inside its body, or leaves a block open that takes the statement
// after the routine into it (stokaro/ptah#7286).
func TestSplitStatementsWithCommentsForDialect_NamedWords(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, routine := range namedWordRoutines {
			t.Run(dialect+"/"+routine, func(t *testing.T) {
				c := qt.New(t)

				statements := sqlutil.SplitStatementsWithCommentsForDialect(routine+";\nSELECT 4;", dialect)

				c.Assert(statements, qt.DeepEquals, []string{routine, "SELECT 4"})
			})
		}
	}
}

// TestSplit_NamedWords cuts the same scripts where the migrator does.
func TestSplit_NamedWords(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		for _, routine := range namedWordRoutines {
			t.Run(dialect+"/"+routine, func(t *testing.T) {
				c := qt.New(t)

				statements := lintscan.Split(routine+";\nSELECT 4;", lintscan.ForDialect(dialect))

				got := make([]string, 0, len(statements))
				for _, statement := range statements {
					got = append(got, statement.SQL)
				}
				c.Assert(got, qt.DeepEquals, []string{routine, "SELECT 4"})
			})
		}
	}
}
