package parser_test

import (
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/parser"
)

// openBodyRoutineScript holds a procedure whose IF no END IF closes, so the
// block tracker still holds its BEGIN open at the delimiter, between two
// tables.
const openBodyRoutineScript = "DELIMITER //\n" +
	"CREATE TABLE open_before (id int)//\n" +
	"CREATE PROCEDURE open_body() BEGIN IF 1 THEN SELECT 1; END//\n" +
	"CREATE TABLE open_after (id int)//\n" +
	"DELIMITER ;\n"

// TestParse_DeclaredDelimiterEndsARoutine_HappyPath reads a routine to the
// delimiter its script declared, whatever the block tracker holds open, as
// the statement splitter of `migrations up` cuts it: the table after it is a
// statement of its own. The body's IF has no END IF, so the routine is kept
// verbatim rather than read into a body; the server is what refuses it. Read
// to the END that closes its BEGIN, the routine is refused as unterminated.
func TestParse_DeclaredDelimiterEndsARoutine_HappyPath(t *testing.T) {
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(openBodyRoutineScript, parser.WithDialect(dialect)).Parse()

			c.Assert(err, qt.IsNil)
			kinds := make([]string, 0, len(statements.Statements))
			for _, statement := range statements.Statements {
				kinds = append(kinds, fmt.Sprintf("%T", statement))
			}
			c.Assert(kinds, qt.DeepEquals, []string{"*ast.CreateTableNode", "*ast.OpaqueRoutineNode", "*ast.CreateTableNode"})
			routine, ok := statements.Statements[1].(*ast.OpaqueRoutineNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(routine.SQL, qt.Equals, "CREATE PROCEDURE open_body() BEGIN IF 1 THEN SELECT 1; END")
		})
	}
}

// TestParseCreateTrigger_DeclaredDelimiterEndsTheBody_HappyPath ends a trigger
// body at the delimiter its script declared, whatever the block tracker holds
// open, so the trigger after it is read as one of its own.
func TestParseCreateTrigger_DeclaredDelimiterEndsTheBody_HappyPath(t *testing.T) {
	script := "DELIMITER //\n" +
		"CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW BEGIN IF NEW.a THEN SET NEW.b = 1; END//\n" +
		"CREATE TRIGGER tr2 BEFORE UPDATE ON t FOR EACH ROW BEGIN END//\n" +
		"DELIMITER ;\n"
	for _, dialect := range []string{"mysql", "mariadb"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)

			bodies := triggerBodies(c, dialect, script)

			c.Assert(bodies, qt.DeepEquals, []string{"BEGIN IF NEW.a THEN SET NEW.b = 1; END", "BEGIN END"})
		})
	}
}
