package lintscan_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/sqlutil"
	"ptah.run/internal/lintscan"
)

// beginlessRoutineStatements are MySQL and MariaDB statements, written without
// their semicolons, whose routine bodies start where the routine reader finds
// them: compound statements written without BEGIN after a parameter list, a
// RETURNS type, a COMMENT string holding a semicolon and SQL SECURITY, a
// labeled loop, and plain statements that call IF() and REPEAT().
var beginlessRoutineStatements = []string{
	"CREATE PROCEDURE p()\nIF (SELECT COUNT(*) FROM t) > 0 THEN\n  UPDATE t SET n = 1;\nEND IF",
	"CREATE FUNCTION f(a INT) RETURNS INT\nIF a > 0 THEN RETURN 1; ELSE RETURN 0; END IF",
	"CREATE PROCEDURE `q`(IN a INT) COMMENT 'IF; END IF' l: LOOP\n  SET a = a + 1;\n  IF a > 3 THEN LEAVE l; END IF;\nEND LOOP l",
	"CREATE PROCEDURE s() SQL SECURITY INVOKER CASE WHEN 1 THEN SELECT 1; ELSE SELECT 2; END CASE",
	"CREATE FUNCTION g(s VARCHAR(10)) RETURNS VARCHAR(40) DETERMINISTIC RETURN IF(s = '', 'x', REPEAT(s, 2))",
	"CREATE PROCEDURE r() SELECT IF(1, 2, 3)",
	"SELECT 1",
}

// beginlessRoutineScript is beginlessRoutineStatements as a script.
var beginlessRoutineScript = strings.Join(beginlessRoutineStatements, ";\n") + ";"

// TestSplitStatementsWithCommentsForDialect_RoutineWithoutBegin keeps each routine
// whole. Read only by BEGIN, a body written without it is cut at its first
// semicolon, and END IF is sent as a statement of its own
// (stokaro/ptah#7265).
func TestSplitStatementsWithCommentsForDialect_RoutineWithoutBegin(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := sqlutil.SplitStatementsWithCommentsForDialect(beginlessRoutineScript, dialect)

			c.Assert(statements, qt.DeepEquals, beginlessRoutineStatements)
		})
	}
}

// TestSplit_RoutineWithoutBegin cuts the same script where the migrator does.
func TestSplit_RoutineWithoutBegin(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements := lintscan.Split(beginlessRoutineScript, lintscan.ForDialect(dialect))

			got := make([]string, 0, len(statements))
			for _, statement := range statements {
				got = append(got, statement.SQL)
			}
			c.Assert(got, qt.DeepEquals, beginlessRoutineStatements)
		})
	}
}
