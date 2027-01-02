package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// TestSplitStatementsWithComments_EndsACaseBeforeAnOperator cuts PL/SQL units in which
// a CASE expression's END is followed by an operator and a second CASE. The
// operator ends the first CASE, so the second CASE opens an expression of its
// own rather than finishing an END CASE, and its END closes no block. Read as
// END CASE, the second END closed the unit's body, and its last statements
// became statements of their own.
func TestSplitStatementsWithComments_EndsACaseBeforeAnOperator(t *testing.T) {
	const function = "CREATE OR REPLACE FUNCTION twocase(a NUMBER) RETURN VARCHAR2 IS r VARCHAR2(10);\nBEGIN\n" +
		"  r := CASE WHEN a = 1 THEN 'a' ELSE 'b' END || CASE WHEN a = 2 THEN 'c' ELSE 'd' END;\n  RETURN r;\nEND twocase;"
	const trigger = "CREATE OR REPLACE TRIGGER tcc_bi BEFORE INSERT ON tcc FOR EACH ROW\nBEGIN\n" +
		"  :NEW.s := CASE WHEN :NEW.a = 1 THEN 'a' END || CASE WHEN :NEW.a = 2 THEN 'b' END;\nEND;"
	const arguments = "CREATE PROCEDURE pargs AS\nBEGIN\n  INSERT INTO t VALUES (CASE WHEN 1 = 1 THEN 1 END, CASE WHEN 1 = 2 THEN 2 END);\n" +
		"  CASE WHEN 1 = 1 THEN NULL; END CASE;\nEND;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "two CASE expressions joined by ||", sql: function + "\nCREATE TABLE after_twocase (id NUMBER);",
			want: []string{function, "CREATE TABLE after_twocase (id NUMBER)"}},
		{name: "two CASE expressions in a trigger", sql: trigger + "\nCREATE TABLE after_tcc (id NUMBER);",
			want: []string{trigger, "CREATE TABLE after_tcc (id NUMBER)"}},
		{name: "two CASE arguments and a CASE statement", sql: arguments + "\nCREATE TABLE t (id NUMBER);",
			want: []string{arguments, "CREATE TABLE t (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}
