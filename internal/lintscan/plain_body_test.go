package lintscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/lintscan"
)

// plainBodyStatements are MySQL and MariaDB statements, written without their
// semicolons, whose words open no body: routines, a trigger and an event whose
// bodies are one plain statement naming a column begin, and views created with
// a DEFINER whose queries name a column function or event and call IF(). The
// last two hold BEGIN ... END bodies after a DEFINER clause.
var plainBodyStatements = []string{
	"CREATE PROCEDURE p3() DELETE FROM t WHERE begin < NOW()",
	"CREATE FUNCTION f1() RETURNS INT DETERMINISTIC RETURN (SELECT begin FROM t LIMIT 1)",
	"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.note = NEW.begin",
	"CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO DELETE FROM sessions WHERE begin < NOW()",
	"CREATE DEFINER=`root`@`localhost` VIEW v AS SELECT function, count(*), IF(a, 1, 2) FROM t",
	"CREATE DEFINER=root@localhost SQL SECURITY INVOKER VIEW v2 AS SELECT event, begin FROM t",
	"CREATE DEFINER='root'@'%' VIEW v3 AS SELECT function FROM t",
	"CREATE DEFINER=CURRENT_USER() PROCEDURE p() BEGIN SELECT 1; SELECT 2; END",
	"CREATE DEFINER = 'root'@'%' AGGREGATE FUNCTION agg(x INT) RETURNS INT BEGIN DECLARE s INT DEFAULT 0; RETURN s; END",
	"SELECT 2",
}

// plainBodyScript is plainBodyStatements as a script.
var plainBodyScript = strings.Join(plainBodyStatements, ";\n") + ";"

// TestSplitStatementsWithCommentsForDialect_PlainBodies ends each statement at its own
// semicolon. Opened as a block at the column begin, a body takes every
// statement after it (stokaro/ptah#7280). Read as an account word, the VIEW of
// a DEFINER clause leaves the column function to open a routine's header, and
// the view takes the statements after it too.
func TestSplitStatementsWithCommentsForDialect_PlainBodies(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := sqlutil.SplitStatementsWithCommentsForDialect(plainBodyScript, dialect)

			c.Assert(statements, qt.DeepEquals, plainBodyStatements)
		})
	}
}

// TestSplit_PlainBodies cuts the same script where the migrator does. This
// scanner gives no backquoted name to the compound state.
func TestSplit_PlainBodies(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := lintscan.Split(plainBodyScript, lintscan.ForDialect(dialect))

			got := make([]string, 0, len(statements))
			for _, statement := range statements {
				got = append(got, statement.SQL)
			}
			c.Assert(got, qt.DeepEquals, plainBodyStatements)
		})
	}
}

// TestSplitStatementsWithCommentsForDialect_MariaDBForLoopFunction keeps a function
// whose body is a FOR loop written without BEGIN whole.
func TestSplitStatementsWithCommentsForDialect_MariaDBForLoopFunction(t *testing.T) {
	c := qt.New(t)
	want := []string{
		"CREATE FUNCTION first3() RETURNS INT DETERMINISTIC FOR i IN 1 .. 3 DO RETURN i; END FOR",
		"CREATE FUNCTION first4() RETURNS INT DETERMINISTIC l: FOR i IN 1 .. 4 DO RETURN i; END FOR l",
		"SELECT 2",
	}

	statements := sqlutil.SplitStatementsWithCommentsForDialect(strings.Join(want, ";\n")+";", "mariadb")

	c.Assert(statements, qt.DeepEquals, want)
}

// TestSplitStatementsWithCommentsForDialect_SQLiteTriggerBody keeps a SQLite trigger
// whole from its BEGIN. A SQLite trigger may leave out FOR EACH ROW and may
// have a WHEN clause before its BEGIN, so its header does not say where the
// body starts.
func TestSplitStatementsWithCommentsForDialect_SQLiteTriggerBody(t *testing.T) {
	c := qt.New(t)
	want := []string{
		"CREATE TRIGGER a AFTER INSERT ON t WHEN NEW.id > 0 BEGIN INSERT INTO log VALUES (1); INSERT INTO log VALUES (2); END",
		"CREATE TRIGGER b AFTER INSERT ON t FOR EACH ROW WHEN NEW.id > 0 BEGIN INSERT INTO log VALUES (1); INSERT INTO log VALUES (2); END",
		"SELECT 2",
	}

	statements := sqlutil.SplitStatementsWithCommentsForDialect(strings.Join(want, ";\n")+";", "sqlite")

	c.Assert(statements, qt.DeepEquals, want)
}
