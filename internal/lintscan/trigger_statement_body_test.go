package lintscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/lintscan"
)

// statementBodyTriggers are MySQL-family triggers whose bodies are each one
// compound statement written without BEGIN, the shapes MySQL 26.10 and MariaDB
// 12.3 store as written. The IF() and REPEAT() functions, also after the THEN
// and the ELSE of a CASE expression, and the guard of DROP TEMPORARY TABLE IF
// EXISTS open nothing inside them; an IF after a WHILE's DO and a REPEAT
// after a label do.
var statementBodyTriggers = []string{
	"CREATE TRIGGER t_bi BEFORE INSERT ON t FOR EACH ROW IF NEW.a > 1 THEN\n" +
		"  SET NEW.note = IF(NEW.a > 5, 'big', REPEAT('o', 2));\n" +
		"ELSE\n" +
		"  CASE NEW.id WHEN 1 THEN SET NEW.note = CASE WHEN NEW.a = 0 THEN IF(NEW.b, 'z', 'y') ELSE REPEAT('x', 2) END; ELSE DROP TEMPORARY TABLE IF EXISTS tmp; END CASE;\n" +
		"END IF",
	"CREATE TRIGGER t_bu BEFORE UPDATE ON t FOR EACH ROW FOLLOWS `t_bx` counter: LOOP\n" +
		"  SET NEW.a = NEW.a + 1;\n" +
		"  steps: REPEAT SET @n = @n + 1; UNTIL @n > 2 END REPEAT steps;\n" +
		"  IF NEW.a >= 10 THEN LEAVE counter; END IF;\n" +
		"END LOOP counter",
	"CREATE TRIGGER t_bd BEFORE DELETE ON t FOR EACH ROW PRECEDES `t_by` WHILE @n < 3 DO IF @n = 1 THEN SET @n = 2; END IF; SET @n = @n + 1; END WHILE",
	"SELECT 1",
}

// statementBodyScript is statementBodyTriggers written one after another,
// each ended by a semicolon, which neither splitter keeps.
var statementBodyScript = strings.Join(statementBodyTriggers, ";\n") + ";"

// TestSplitStatementsWithCommentsForDialect_TriggerCompoundStatementBody ends a trigger
// whose body is one compound statement without BEGIN at the semicolon after the
// END that closes it, on every dialect with MySQL's trigger grammar and in a
// script read with no dialect. A FOLLOWS clause with a quoted name and a
// label, or a PRECEDES clause with a quoted name, stand between the header and
// the body. A splitter that reads only BEGIN ...
// END bodies ends the first trigger after its first SET and runs END IF as a
// statement of its own (stokaro/ptah#7253).
func TestSplitStatementsWithCommentsForDialect_TriggerCompoundStatementBody(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
	}{
		{name: "MySQL", dialect: "mysql"},
		{name: "MariaDB", dialect: "mariadb"},
		{name: "no dialect", dialect: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements := sqlutil.SplitStatementsWithCommentsForDialect(statementBodyScript, test.dialect)

			c.Assert(statements, qt.DeepEquals, statementBodyTriggers)
		})
	}
}

// TestSplit_TriggerCompoundStatementBody cuts the same script where the
// migrator does. The linter does not feed the tracker a quoted name, so the
// label after FOLLOWS `t_bx` and the WHILE after PRECEDES `t_by` reach it
// where the trigger name would.
func TestSplit_TriggerCompoundStatementBody(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := lintscan.Split(statementBodyScript, lintscan.ForDialect(dialect))

			got := make([]string, 0, len(statements))
			for _, statement := range statements {
				got = append(got, statement.SQL)
			}
			c.Assert(got, qt.DeepEquals, statementBodyTriggers)
		})
	}
}
