package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// TestSplitStatementsWithComments_ReadsFunctionAsAColumnInAPLSQLStatement cuts PL/SQL
// units whose statements name a column FUNCTION or PROCEDURE, neither of which
// SQL reserves. Read as a subprogram's header, the word made the IS of IS NULL
// open a block nothing closes, and the unit took every statement after it.
// Each is a header only where a declaration starts in a declaration section,
// after its modifiers: a nested procedure, a type body's MEMBER and
// CONSTRUCTOR functions and a package body's functions still open their
// blocks, and a cursor's query, which starts with CURSOR, opens none.
func TestSplitStatementsWithComments_ReadsFunctionAsAColumnInAPLSQLStatement(t *testing.T) {
	const packageBody = "CREATE OR REPLACE PACKAGE BODY fpkg AS\n  FUNCTION g RETURN NUMBER IS v NUMBER;\n  BEGIN\n" +
		"    SELECT function INTO v FROM fcol WHERE id IS NULL AND ROWNUM = 1;\n    RETURN v;\n  END g;\nEND fpkg;"
	const procedureColumn = "CREATE PROCEDURE pcol AS\nBEGIN\n  UPDATE fcol SET procedure = 1 WHERE procedure IS NULL;\nEND;"
	const cursor = "CREATE OR REPLACE PACKAGE BODY cpkg AS\n  CURSOR c IS SELECT function FROM fcol WHERE id IS NULL;\n" +
		"  PROCEDURE p IS\n  BEGIN\n    NULL;\n  END;\nEND cpkg;"
	const nested = "CREATE PROCEDURE outer_p AS\n  PROCEDURE inner_p IS\n  BEGIN\n    NULL;\n  END;\nBEGIN\n  inner_p;\nEND;"
	const typeBody = "CREATE TYPE BODY pt AS\n  CONSTRUCTOR FUNCTION pt(n NUMBER) RETURN SELF AS RESULT IS\n  BEGIN\n" +
		"    SELF.n := n;\n    RETURN;\n  END;\n  MAP MEMBER FUNCTION k RETURN NUMBER IS\n  BEGIN\n    RETURN n;\n  END;\nEND;"
	const initialization = "CREATE PACKAGE BODY ipkg AS\n  n NUMBER;\nBEGIN\n  SELECT function INTO n FROM fcol WHERE id IS NULL;\nEND ipkg;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "a column named FUNCTION in a package body's function", sql: packageBody + "\nCREATE TABLE after_fcol (id NUMBER);",
			want: []string{packageBody, "CREATE TABLE after_fcol (id NUMBER)"}},
		{name: "a column named PROCEDURE in a procedure", sql: procedureColumn + "\nCREATE TABLE t (id NUMBER);",
			want: []string{procedureColumn, "CREATE TABLE t (id NUMBER)"}},
		{name: "a column named FUNCTION in a cursor's query", sql: cursor + "\nCREATE TABLE t (id NUMBER);",
			want: []string{cursor, "CREATE TABLE t (id NUMBER)"}},
		{name: "a column named FUNCTION in a package's initialization", sql: initialization + "\nCREATE TABLE t (id NUMBER);",
			want: []string{initialization, "CREATE TABLE t (id NUMBER)"}},
		{name: "a nested procedure", sql: nested + "\nCREATE TABLE t (id NUMBER);", want: []string{nested, "CREATE TABLE t (id NUMBER)"}},
		{name: "a type body's CONSTRUCTOR and MAP MEMBER functions", sql: typeBody + "\nCREATE TABLE t (id NUMBER);",
			want: []string{typeBody, "CREATE TABLE t (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}
