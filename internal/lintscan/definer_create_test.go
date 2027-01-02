package lintscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/lintscan"
)

// definerStatements are MySQL-family CREATE statements whose DEFINER clause
// stands before the object kind, written without their terminating
// semicolons: a trigger and a procedure with a BEGIN ... END body, a trigger
// whose body is one compound statement, the unquoted and CURRENT_USER
// spellings of the account, and a view with SQL SECURITY, which holds no body
// and ends at its own semicolon.
var definerStatements = []string{
	"CREATE DEFINER=`root`@`localhost` TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW BEGIN\n" +
		"  SET NEW.note = 'a';\n  SET NEW.note = CONCAT(NEW.note, 'b');\nEND",
	"CREATE DEFINER=`root`@`%` TRIGGER t_bu BEFORE UPDATE ON t FOR EACH ROW IF NEW.id > 5 THEN\n" +
		"  SET NEW.note = 'big';\nELSE\n  SET NEW.note = 'small';\nEND IF",
	"CREATE DEFINER=root@localhost PROCEDURE p()\nBEGIN\n  INSERT INTO t (id) VALUES (1);\n  SELECT 1;\nEND",
	"CREATE DEFINER=CURRENT_USER() FUNCTION f() RETURNS int DETERMINISTIC\nBEGIN\n  DECLARE n int DEFAULT 1;\n  RETURN n;\nEND",
	"CREATE DEFINER=`root`@`localhost` SQL SECURITY INVOKER VIEW v AS SELECT id FROM t",
	"SELECT 1",
}

// definerScript is definerStatements as a script, each statement followed by
// its semicolon.
var definerScript = strings.Join(definerStatements, ";\n") + ";"

// TestSplitStatementsWithCommentsForDialect_DefinerCreate keeps each body whole: the
// account the DEFINER clause names is no object kind, so the CREATE stays
// compound up to the TRIGGER, PROCEDURE or FUNCTION after it.
func TestSplitStatementsWithCommentsForDialect_DefinerCreate(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := sqlutil.SplitStatementsWithCommentsForDialect(definerScript, dialect)

			c.Assert(statements, qt.DeepEquals, definerStatements)
		})
	}
}

// TestSplit_DefinerCreate cuts the same script where the migrator does. The
// linter feeds the tracker no quoted name, so it reads the backquoted account
// as nothing and the unquoted one as words.
func TestSplit_DefinerCreate(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := lintscan.Split(definerScript, lintscan.ForDialect(dialect))

			got := make([]string, 0, len(statements))
			for _, statement := range statements {
				got = append(got, statement.SQL)
			}
			c.Assert(got, qt.DeepEquals, definerStatements)
		})
	}
}
