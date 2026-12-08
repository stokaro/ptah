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

// TestSplitSQLStatementsForDialect_BlockWords ends each body at the END that
// closes its block. Counted wherever they stand, the column begin opens a
// block that no END closes, and the column end closes the routine early
// (stokaro/ptah#7282).
func TestSplitSQLStatementsForDialect_BlockWords(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := sqlutil.SplitSQLStatementsForDialect(blockWordScript, dialect)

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
