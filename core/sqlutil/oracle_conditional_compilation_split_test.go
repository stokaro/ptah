package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// TestSplitStatementsWithComments_ReadsASubprogramAfterAConditionalCompilationDirective
// cuts PL/SQL units whose declaration section holds a conditional compilation
// directive before a FUNCTION or a PROCEDURE declaration. The server compiles
// one branch of a $IF, so each branch is read from the state the $IF found,
// and a subprogram after $END is a declaration as it would be without the
// directive. SQL*Plus runs each script as two statements.
func TestSplitStatementsWithComments_ReadsASubprogramAfterAConditionalCompilationDirective(t *testing.T) {
	const guarded = "CREATE OR REPLACE PACKAGE BODY ccpk AS\n  $IF DBMS_DB_VERSION.VER_LE_19 $THEN\n" +
		"  PROCEDURE old_p IS BEGIN NULL; END old_p;\n  $END\n  PROCEDURE p IS BEGIN NULL; END p;\nEND ccpk;"
	const errorGuard = "CREATE OR REPLACE PACKAGE BODY epk AS\n" +
		"  $IF NOT DBMS_DB_VERSION.VER_LE_11 $THEN $ERROR 'too old' $END $END\n" +
		"  FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nEND epk;"
	const guardedVariable = "CREATE OR REPLACE PACKAGE BODY vpk AS\n  $IF DBMS_DB_VERSION.VER_LE_19 $THEN\n" +
		"  g_old NUMBER;\n  $END\n  FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nEND vpk;"
	// Each branch writes its own header for one body, so a branch read after
	// the one before it would see two headers.
	const alternativeHeaders = "CREATE OR REPLACE PACKAGE BODY hpk AS\n" +
		"  $IF DBMS_DB_VERSION.VER_LE_19 $THEN FUNCTION f RETURN NUMBER IS\n" +
		"  $ELSIF DBMS_DB_VERSION.VER_LE_21 $THEN FUNCTION f RETURN NUMBER RESULT_CACHE IS\n" +
		"  $ELSE FUNCTION f RETURN NUMBER DETERMINISTIC IS\n  $END\n" +
		"  BEGIN RETURN 1; END f;\n  PROCEDURE p IS BEGIN NULL; END p;\nEND hpk;"
	const nestedDirectives = "CREATE OR REPLACE PACKAGE BODY npk AS\n" +
		"  $IF DBMS_DB_VERSION.VER_LE_19 $THEN\n    $IF DBMS_DB_VERSION.VER_LE_12 $THEN g_x NUMBER; $ELSE g_x INTEGER; $END\n" +
		"  $ELSE\n    g_x PLS_INTEGER;\n  $END\n  PROCEDURE p IS BEGIN NULL; END p;\nEND npk;"
	const statementDirective = "CREATE OR REPLACE PROCEDURE sp IS\n  n NUMBER;\nBEGIN\n" +
		"  $IF DBMS_DB_VERSION.VER_LE_19 $THEN n := 1; $ELSE n := CASE WHEN n IS NULL THEN 2 END; $END\nEND sp;"
	// The condition in the header holds an IS, which opens no body.
	const headerDirective = "CREATE OR REPLACE FUNCTION hf RETURN NUMBER\n" +
		"  $IF DBMS_DB_VERSION.VERSION IS NOT NULL $THEN AUTHID CURRENT_USER $END\nIS\n" +
		"  FUNCTION g RETURN NUMBER IS BEGIN RETURN 1; END;\nBEGIN\n  RETURN g;\nEND;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "a procedure inside $IF and one after $END", sql: guarded + "\nCREATE TABLE t (id NUMBER);",
			want: []string{guarded, "CREATE TABLE t (id NUMBER)"}},
		{name: "a function after a $ERROR guard", sql: errorGuard + "\nCREATE TABLE t (id NUMBER);",
			want: []string{errorGuard, "CREATE TABLE t (id NUMBER)"}},
		{name: "a function after a guarded variable", sql: guardedVariable + "\nCREATE TABLE t (id NUMBER);",
			want: []string{guardedVariable, "CREATE TABLE t (id NUMBER)"}},
		{name: "a header written once per branch", sql: alternativeHeaders + "\nCREATE TABLE t (id NUMBER);",
			want: []string{alternativeHeaders, "CREATE TABLE t (id NUMBER)"}},
		{name: "a $IF inside a branch", sql: nestedDirectives + "\nCREATE TABLE t (id NUMBER);",
			want: []string{nestedDirectives, "CREATE TABLE t (id NUMBER)"}},
		{name: "statements inside the branches", sql: statementDirective + "\nCREATE TABLE t (id NUMBER);",
			want: []string{statementDirective, "CREATE TABLE t (id NUMBER)"}},
		{name: "a directive in the header", sql: headerDirective + "\nCREATE TABLE t (id NUMBER);",
			want: []string{headerDirective, "CREATE TABLE t (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithComments_KeepsAUnitWhoseBranchesEachEndIt keeps one unit whose
// conditional compilation branches each close its outermost block. The server
// compiles one branch, so a semicolon inside a branch ends nothing, and the
// unit runs to the terminator line after $END. Cut at the first END;, the
// rest of the unit was sent as three statements of its own, one of them an
// END read as a transaction control statement.
func TestSplitStatementsWithComments_KeepsAUnitWhoseBranchesEachEndIt(t *testing.T) {
	const twoBranches = "CREATE FUNCTION f3 RETURN NUMBER IS\nBEGIN\n" +
		"  $IF $$flag $THEN RETURN 1; END;\n  $ELSE RETURN 2; END;\n  $END"
	const threeBranches = "CREATE OR REPLACE PROCEDURE p3 IS\nBEGIN\n" +
		"  $IF $$a $THEN NULL; END p3;\n  $ELSIF $$b $THEN BEGIN NULL; END; END p3;\n  $ELSE NULL; END p3;\n  $END"
	const nestedBranches = "CREATE FUNCTION f4 RETURN NUMBER IS\nBEGIN\n" +
		"  $IF $$a $THEN $IF $$b $THEN RETURN 1; END; $ELSE RETURN 2; END; $END\n  $ELSE RETURN 3; END;\n  $END"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "two branches", sql: twoBranches + "\n/\nCREATE TABLE t (id NUMBER);",
			want: []string{twoBranches, "CREATE TABLE t (id NUMBER)"}},
		{name: "three branches with a label", sql: threeBranches + "\n/\nCREATE TABLE t (id NUMBER);",
			want: []string{threeBranches, "CREATE TABLE t (id NUMBER)"}},
		{name: "a $IF inside a branch", sql: nestedBranches + "\n/\nCREATE TABLE t (id NUMBER);",
			want: []string{nestedBranches, "CREATE TABLE t (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithComments_ReadsAnAsInsideAStandaloneUnitsParameters cuts
// standalone units whose parameter defaults hold an AS or an IS: the AS of a
// CAST and the IS of a CASE condition open no body, so the subprogram the
// declaration section declares is a declaration and the unit ends at the END
// of its own block.
func TestSplitStatementsWithComments_ReadsAnAsInsideAStandaloneUnitsParameters(t *testing.T) {
	const cast = "CREATE FUNCTION f(p NUMBER DEFAULT CAST(1 AS NUMBER)) RETURN NUMBER IS " +
		"FUNCTION g RETURN NUMBER IS BEGIN RETURN 1; END; BEGIN RETURN g; END;"
	const quotedName = "CREATE PROCEDURE \"APP\".\"P\"(p VARCHAR2 DEFAULT CASE WHEN USER IS NULL THEN 'a' END) AS " +
		"PROCEDURE q IS BEGIN NULL; END; BEGIN q; END;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "the AS of a CAST", sql: cast + "\nCREATE TABLE t (id NUMBER);", want: []string{cast, "CREATE TABLE t (id NUMBER)"}},
		{name: "the IS of a condition after a quoted name", sql: quotedName + "\nCREATE TABLE t (id NUMBER);",
			want: []string{quotedName, "CREATE TABLE t (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}
