package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/parser"
)

// routineBodiesWithInlineWords are MySQL routine bodies holding an IF or a
// REPEAT that opens no block: the REPEAT() function and the IF EXISTS and IF NOT
// EXISTS guards, beside an IF statement whose condition is an EXISTS subquery
// and a REPEAT statement. The last two run the IF() and REPEAT() functions, and
// a CASE expression, in the statement of a DECLARE ... HANDLER, after each kind
// of condition.
var routineBodiesWithInlineWords = []string{
	"BEGIN\n  DECLARE r VARCHAR(40);\n  SET r = CONCAT(s, REPEAT('x', 3));\n  RETURN r;\nEND",
	"BEGIN\n  DROP TEMPORARY TABLE IF EXISTS tmp;\n  CREATE TEMPORARY TABLE IF NOT EXISTS tmp (id INT);\n" +
		"  IF NOT EXISTS (SELECT 1 FROM tmp) THEN INSERT INTO tmp VALUES (1); END IF;\n" +
		"  REPEAT SET n = n - 1; UNTIL n < 1 END REPEAT;\nEND",
	"BEGIN\n  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SELECT IF(1, 2, 3);\n" +
		"  DECLARE CONTINUE HANDLER FOR NOT FOUND SELECT REPEAT('a', 2);\n" +
		"  DECLARE CONTINUE HANDLER FOR SQLWARNING SELECT CASE WHEN a THEN REPEAT('x', 2) END;\n" +
		"  DECLARE CONTINUE HANDLER FOR 1062 SELECT IF(1, 2, 3);\n" +
		"  DECLARE CONTINUE HANDLER FOR SQLSTATE VALUE '22012' SELECT REPEAT('b', 2);\n" +
		"  DECLARE CONTINUE HANDLER FOR dup_key, SQLSTATE '22003' SELECT IF(1, 2, 3);\n" +
		"  SELECT 1;\nEND",
	"BEGIN\n  DECLARE EXIT HANDLER FOR SQLEXCEPTION RETURN IF(@x, 1, 0);\n  RETURN 1;\nEND",
}

// TestParse_MySQLRoutineInlineWords_HappyPath ends each routine at its own END
// and reads the routine after it, on MySQL and MariaDB. Counted as blocks, the
// REPEAT() call and the IF EXISTS guard are never closed, and the file is
// refused as an unterminated routine body (stokaro/ptah#7254,
// stokaro/ptah#7255). So is a handler's SELECT read as a condition name, which
// leaves the IF() or REPEAT() call after it to open a block.
func TestParse_MySQLRoutineInlineWords_HappyPath(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			script := "CREATE FUNCTION pad3(s VARCHAR(10)) RETURNS VARCHAR(40) DETERMINISTIC\n" + routineBodiesWithInlineWords[0] + ";\n" +
				"CREATE PROCEDURE scratch(IN n INT)\n" + routineBodiesWithInlineWords[1] + ";\n" +
				"CREATE PROCEDURE handled(IN a INT)\n" + routineBodiesWithInlineWords[2] + ";\n" +
				"CREATE FUNCTION guarded() RETURNS INT DETERMINISTIC\n" + routineBodiesWithInlineWords[3] + ";\n"

			statements, err := parser.NewParser(script, parser.WithDialect(dialect)).Parse()

			c.Assert(err, qt.IsNil)
			bodies := make([]string, 0, len(statements.Statements))
			for _, statement := range statements.Statements {
				routine, ok := statement.(*ast.RoutineNode)
				c.Assert(ok, qt.IsTrue, qt.Commentf("parsed %T", statement))
				bodies = append(bodies, routine.Body.SQL)
			}
			c.Assert(bodies, qt.DeepEquals, routineBodiesWithInlineWords)
		})
	}
}

// TestParse_AtomicFunctionBodyCallsRepeat_HappyPath reads a BEGIN ATOMIC
// function body that calls repeat() to its END and reads the table after it,
// on PostgreSQL and with no dialect. Counted as a REPEAT block, the call is
// never closed, and the file is refused as an unterminated SQL function body
// (stokaro/ptah#7258).
func TestParse_AtomicFunctionBodyCallsRepeat_HappyPath(t *testing.T) {
	const body = "BEGIN ATOMIC\n  SELECT s || repeat('x', 3);\nEND"
	const sql = "CREATE FUNCTION pad3(s text) RETURNS text LANGUAGE sql\n" + body + ";\nCREATE TABLE t (id int);\n"
	for _, dialect := range []string{"postgres", ""} {
		t.Run("dialect "+dialect, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(sql, parser.WithDialect(dialect)).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 2)
			function, ok := statements.Statements[0].(*ast.CreateFunctionNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(function.Body, qt.Equals, body)
			_, ok = statements.Statements[1].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue)
		})
	}
}

// statementStartRoutines are MySQL routines whose IF conditions start with a
// parenthesis, the first two with an IF statement for a body and no BEGIN,
// which the parser keeps whole as an opaque routine.
var statementStartRoutines = []string{
	"CREATE FUNCTION sign1(a INT) RETURNS INT DETERMINISTIC\nIF (a) > 0 THEN RETURN 1; ELSE RETURN IF(a < 0, -1, 0); END IF",
	"CREATE PROCEDURE mark(IN a INT)\nIF (a) OR (a > 1) THEN SET @b = 1; END IF",
}

// statementStartBodies are the BEGIN ... END bodies of two more: IF conditions
// that start with a subquery and with a parenthesized term, and an IF() call
// added to a CASE expression.
var statementStartBodies = []string{
	"BEGIN\n  IF (SELECT COUNT(*) FROM t) > 0 THEN UPDATE t SET n = 1; END IF;\n  IF (a) OR (b) THEN SET @c = 1; END IF;\nEND",
	"BEGIN\n  DECLARE x INT;\n  SET x = IF(a > 0, 1, 2) + CASE WHEN b > 0 THEN 10 ELSE 20 END;\n  RETURN x;\nEND",
}

// TestParse_MySQLRoutineStatementStart_HappyPath ends each routine at its own
// last END and reads the routine after it, on MySQL and MariaDB. An IF opens a
// block where a statement starts, and a routine's body starts one; the IF NOT
// EXISTS of MariaDB's CREATE PROCEDURE, in the header, opens none. Read by the
// THEN after the parenthesis that closes the first one, `IF (a) OR (b) THEN`
// is the IF() function, and its END IF is refused as "unsupported SQL
// statement" (stokaro/ptah#7262).
func TestParse_MySQLRoutineStatementStart_HappyPath(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			script := statementStartRoutines[0] + ";\n" + statementStartRoutines[1] + ";\n" +
				"CREATE PROCEDURE IF NOT EXISTS mark2(IN a INT, IN b INT)\n" + statementStartBodies[0] + ";\n" +
				"CREATE FUNCTION pick(a INT, b INT) RETURNS INT DETERMINISTIC\n" + statementStartBodies[1] + ";\n"

			statements, err := parser.NewParser(script, parser.WithDialect(dialect)).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 4)
			opaque := make([]string, 0, 2)
			for _, statement := range statements.Statements[:2] {
				routine, ok := statement.(*ast.OpaqueRoutineNode)
				c.Assert(ok, qt.IsTrue, qt.Commentf("parsed %T", statement))
				opaque = append(opaque, routine.SQL)
			}
			bodies := make([]string, 0, 2)
			for _, statement := range statements.Statements[2:] {
				routine, ok := statement.(*ast.RoutineNode)
				c.Assert(ok, qt.IsTrue, qt.Commentf("parsed %T", statement))
				bodies = append(bodies, routine.Body.SQL)
			}
			c.Assert(opaque, qt.DeepEquals, statementStartRoutines)
			c.Assert(bodies, qt.DeepEquals, statementStartBodies)
		})
	}
}

// forLoopFunction is a MariaDB function whose body is a FOR loop written
// without BEGIN.
const forLoopFunction = "CREATE FUNCTION first3() RETURNS INT DETERMINISTIC\nFOR i IN 1 .. 3 DO RETURN i; END FOR"

// TestParse_MariaDBForLoopFunction_HappyPath keeps forLoopFunction whole and
// reads the table after it. A function's body starts at a FOR as a procedure's
// does. Read only from an IF, CASE, LOOP, WHILE, REPEAT, BEGIN or RETURN, the
// body starts at none of them, and the END FOR left after the function's first
// semicolon is refused.
func TestParse_MariaDBForLoopFunction_HappyPath(t *testing.T) {
	c := qt.New(t)

	statements, err := parser.NewParser(forLoopFunction+";\nCREATE TABLE t (id int);\n", parser.WithDialect("mariadb")).Parse()

	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 2)
	routine, ok := statements.Statements[0].(*ast.OpaqueRoutineNode)
	c.Assert(ok, qt.IsTrue, qt.Commentf("parsed %T", statements.Statements[0]))
	c.Assert(routine.SQL, qt.Equals, forLoopFunction)
	_, ok = statements.Statements[1].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue)
}
