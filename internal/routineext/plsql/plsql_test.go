package plsql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/parser"
)

// routineTexts is the statement text of each routine the parser reads from
// script, in order.
func routineTexts(c *qt.C, script string) []string {
	c.Helper()
	statements, err := parser.NewParser(script, parser.WithDialect(platform.Oracle)).Parse()
	c.Assert(err, qt.IsNil)
	texts := make([]string, 0, len(statements.Statements))
	for _, statement := range statements.Statements {
		routine, ok := statement.(*ast.RoutineNode)
		c.Assert(ok, qt.IsTrue, qt.Commentf("statement %T", statement))
		texts = append(texts, routine.SQL)
	}
	return texts
}

// splitTexts is the text of each statement the Oracle splitter cuts script
// into, the cut a migration executes.
func splitTexts(script string) []string {
	var texts []string
	for _, statement := range sqlutil.SplitSourceStatements(script, platform.Oracle) {
		texts = append(texts, statement.Text)
	}
	return texts
}

// TestCreate_CutsARoutineWhereTheSplitterCuts reads routines whose bodies
// hold semicolons the statement does not end at: nested blocks, CASE, IF and
// LOOP ends, a string and a comment that say END;, a quoted literal, and a
// closing name. The parser ends each routine where the Oracle splitter does,
// the semicolon after the body's END included, so the schema reader and the
// executor of one script agree on every unit.
func TestCreate_CutsARoutineWhereTheSplitterCuts(t *testing.T) {
	tests := []struct {
		name   string
		script string
		want   []string
	}{
		{
			name: "nested blocks and control ends",
			script: "CREATE OR REPLACE PROCEDURE p IS\n  n NUMBER := 0;\nBEGIN\n  BEGIN\n    n := CASE WHEN n = 0 THEN 1 ELSE 2 END;\n  END;\n" +
				"  IF n = 1 THEN NULL; END IF;\n  LOOP EXIT; END LOOP;\nEND p;\nCREATE FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\n",
			want: []string{
				"CREATE OR REPLACE PROCEDURE p IS\n  n NUMBER := 0;\nBEGIN\n  BEGIN\n    n := CASE WHEN n = 0 THEN 1 ELSE 2 END;\n  END;\n" +
					"  IF n = 1 THEN NULL; END IF;\n  LOOP EXIT; END LOOP;\nEND p;",
				"CREATE FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;",
			},
		},
		{
			name: "a string and a comment that say END",
			script: "CREATE PROCEDURE p AS\n  s VARCHAR2(20) := 'END; x';\nBEGIN\n  -- END;\n  s := q'[a; END;]';\nEND;\n" +
				"CREATE PROCEDURE q AS BEGIN NULL; END q;",
			want: []string{
				"CREATE PROCEDURE p AS\n  s VARCHAR2(20) := 'END; x';\nBEGIN\n  -- END;\n  s := q'[a; END;]';\nEND;",
				"CREATE PROCEDURE q AS BEGIN NULL; END q;",
			},
		},
		{
			name:   "a function with parameters and a declaration section",
			script: "CREATE OR REPLACE FUNCTION rt(p IN NUMBER, q IN OUT NOCOPY VARCHAR2) RETURN NUMBER AUTHID DEFINER IS\n  v NUMBER := 1;\nBEGIN\n  RETURN p + v;\nEND;\n",
			want:   []string{"CREATE OR REPLACE FUNCTION rt(p IN NUMBER, q IN OUT NOCOPY VARCHAR2) RETURN NUMBER AUTHID DEFINER IS\n  v NUMBER := 1;\nBEGIN\n  RETURN p + v;\nEND;"},
		},
		{
			name: "a subprogram after a conditional compilation directive",
			script: "CREATE OR REPLACE FUNCTION f RETURN NUMBER IS\n  $IF DBMS_DB_VERSION.VER_LE_19 $THEN\n  g_old NUMBER;\n  $END\n" +
				"  FUNCTION g RETURN NUMBER IS BEGIN RETURN 1; END;\nBEGIN\n  RETURN g;\nEND;\nCREATE PROCEDURE q AS BEGIN NULL; END q;",
			want: []string{
				"CREATE OR REPLACE FUNCTION f RETURN NUMBER IS\n  $IF DBMS_DB_VERSION.VER_LE_19 $THEN\n  g_old NUMBER;\n  $END\n" +
					"  FUNCTION g RETURN NUMBER IS BEGIN RETURN 1; END;\nBEGIN\n  RETURN g;\nEND;",
				"CREATE PROCEDURE q AS BEGIN NULL; END q;",
			},
		},
		{
			name: "an AS inside a parameter default",
			script: "CREATE OR REPLACE FUNCTION f(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER IS\n" +
				"  FUNCTION g RETURN NUMBER IS BEGIN RETURN 1; END;\nBEGIN\n  RETURN g;\nEND;\nCREATE PROCEDURE q AS BEGIN NULL; END q;",
			want: []string{
				"CREATE OR REPLACE FUNCTION f(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER IS\n" +
					"  FUNCTION g RETURN NUMBER IS BEGIN RETURN 1; END;\nBEGIN\n  RETURN g;\nEND;",
				"CREATE PROCEDURE q AS BEGIN NULL; END q;",
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := routineTexts(c, test.script)

			c.Assert(got, qt.DeepEquals, test.want)
			c.Assert(splitTexts(test.script), qt.DeepEquals, test.want)
		})
	}
}
