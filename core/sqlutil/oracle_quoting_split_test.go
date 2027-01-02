package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// TestSplitStatementsWithComments_ReadsAnOracleAlternativeQuotedLiteralWhole cuts
// Oracle scripts whose q'...' literals hold a semicolon and an apostrophe.
// Oracle ends such a literal at its delimiter's closing form and a quote, so
// the semicolon inside ends nothing and the apostrophe opens no string.
func TestSplitStatementsWithComments_ReadsAnOracleAlternativeQuotedLiteralWhole(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			name: "square brackets",
			sql:  "INSERT INTO notes (body) VALUES (q'[it's END; x]');\nCREATE TABLE t (id NUMBER);",
			want: []string{"INSERT INTO notes (body) VALUES (q'[it's END; x]')", "CREATE TABLE t (id NUMBER)"},
		},
		{
			name: "a delimiter that closes itself, and a national literal",
			sql:  "INSERT INTO notes (body) VALUES (q'#a; b'#' || NQ'{c; d'}');\nCREATE TABLE t (id NUMBER);",
			want: []string{"INSERT INTO notes (body) VALUES (q'#a; b'#' || NQ'{c; d'}')", "CREATE TABLE t (id NUMBER)"},
		},
		{
			name: "inside an anonymous block",
			sql:  "BEGIN\n  INSERT INTO notes (body) VALUES (q'[it's END; here]');\nEND;\nCREATE TABLE t (id NUMBER);",
			want: []string{"BEGIN\n  INSERT INTO notes (body) VALUES (q'[it's END; here]');\nEND;", "CREATE TABLE t (id NUMBER)"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithComments_AlternativeQuotingIsOracleOnly cuts text on
// PostgreSQL, where q is a name and each apostrophe opens or closes an
// ordinary string, so the one inside the brackets leaves the rest of the
// script inside a string, as PostgreSQL reads it.
func TestSplitStatementsWithComments_AlternativeQuotingIsOracleOnly(t *testing.T) {
	c := qt.New(t)
	const script = "SELECT q'[it's]' AS x;\nSELECT 'y';"

	got := sqlutil.SplitStatementsWithCommentsForDialect(script, platform.Postgres)

	c.Assert(got, qt.DeepEquals, []string{script})
}

// TestSplitStatementsWithComments_ReadsAnOracleInquiryDirectiveAsAWord cuts Oracle
// scripts that use a PL/SQL inquiry directive, such as $$PLSQL_UNIT. Oracle
// has no dollar quotes, so $$ opens no string, and a directive inside a $ERROR
// message is part of the message.
func TestSplitStatementsWithComments_ReadsAnOracleInquiryDirectiveAsAWord(t *testing.T) {
	const procedure = "CREATE OR REPLACE PROCEDURE p IS\nBEGIN\n  DBMS_OUTPUT.PUT_LINE($$PLSQL_UNIT || $$my_flag);\nEND;"
	const errorMessage = "CREATE OR REPLACE PACKAGE BODY epk AS\n" +
		"  $IF DBMS_DB_VERSION.VER_LE_11 $THEN $ERROR 'too old: ' || $$PLSQL_UNIT $END $END\n" +
		"  FUNCTION f RETURN NUMBER IS BEGIN RETURN 1; END;\nEND epk;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "a terminator line after the unit", sql: procedure + "\n/\nCREATE TABLE t (id NUMBER);",
			want: []string{procedure, "CREATE TABLE t (id NUMBER)"}},
		{name: "two directives in one unit", sql: procedure + "\nCREATE TABLE t (id NUMBER);\nSELECT $$x FROM dual;",
			want: []string{procedure, "CREATE TABLE t (id NUMBER)", "SELECT $$x FROM dual"}},
		{name: "a directive in a $ERROR message", sql: errorMessage + "\nCREATE TABLE t (id NUMBER);",
			want: []string{errorMessage, "CREATE TABLE t (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithComments_DollarQuotesStayOnPostgreSQL cuts the text of a
// dollar-quoted body on PostgreSQL, where $$ opens a string that keeps the
// semicolons inside it.
func TestSplitStatementsWithComments_DollarQuotesStayOnPostgreSQL(t *testing.T) {
	c := qt.New(t)
	const do = "DO $$BEGIN PERFORM 1; END$$"

	got := sqlutil.SplitStatementsWithCommentsForDialect(do+";\nSELECT 1;", platform.Postgres)

	c.Assert(got, qt.DeepEquals, []string{do, "SELECT 1"})
}
