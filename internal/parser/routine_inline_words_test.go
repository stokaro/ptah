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
// and a REPEAT statement.
var routineBodiesWithInlineWords = []string{
	"BEGIN\n  DECLARE r VARCHAR(40);\n  SET r = CONCAT(s, REPEAT('x', 3));\n  RETURN r;\nEND",
	"BEGIN\n  DROP TEMPORARY TABLE IF EXISTS tmp;\n  CREATE TEMPORARY TABLE IF NOT EXISTS tmp (id INT);\n" +
		"  IF NOT EXISTS (SELECT 1 FROM tmp) THEN INSERT INTO tmp VALUES (1); END IF;\n" +
		"  REPEAT SET n = n - 1; UNTIL n < 1 END REPEAT;\nEND",
}

// TestParse_MySQLRoutineInlineWords_HappyPath ends each routine at its own END
// and reads the routine after it, on MySQL and MariaDB. Counted as blocks, the
// REPEAT() call and the IF EXISTS guard are never closed, and the file is
// refused as an unterminated routine body (stokaro/ptah#7254,
// stokaro/ptah#7255).
func TestParse_MySQLRoutineInlineWords_HappyPath(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			script := "CREATE FUNCTION pad3(s VARCHAR(10)) RETURNS VARCHAR(40) DETERMINISTIC\n" + routineBodiesWithInlineWords[0] + ";\n" +
				"CREATE PROCEDURE scratch(IN n INT)\n" + routineBodiesWithInlineWords[1] + ";\n"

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
