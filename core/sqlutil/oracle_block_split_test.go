package sqlutil_test

import (
	"regexp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// TestSplitStatementsWithComments_KeepsInlineMLECodeWhole cuts inline MLE call specs,
// whose JavaScript code sits between delimiters after MLE LANGUAGE
// JAVASCRIPT. The code is no SQL: it holds semicolons and apostrophes, which
// ended the call spec or opened a string that ran to the end of the script.
// Oracle takes the opening delimiter up to the next whitespace and ends the
// code at the first occurrence of the closing one, measured on 23.26.3: {{
// closes with }}, ({ with }), and a delimiter that is not only opening
// brackets, such as js, with itself.
func TestSplitStatementsWithComments_KeepsInlineMLECodeWhole(t *testing.T) {
	const braces = "CREATE OR REPLACE FUNCTION mle_f RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT {{ let a = 1; return a; }};"
	const quotes = "CREATE FUNCTION mle_q RETURN VARCHAR2 AS MLE LANGUAGE JAVASCRIPT PURE\n{{\n  // it's a comment;\n" +
		"  return 'a;' + \"b;\";\n}};"
	const word = "CREATE PROCEDURE mle_w AS MLE LANGUAGE javascript js console.log('x;'); js;"
	const mixed = "CREATE FUNCTION mle_m RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT /* code */ ({ return 1; });"
	const packageBody = "CREATE OR REPLACE PACKAGE BODY mpkg AS\n  FUNCTION f RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT {{ return 1; }};\n" +
		"  PROCEDURE p IS\n  BEGIN\n    NULL;\n  END;\nEND mpkg;"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "braces", sql: braces + "\nCREATE TABLE after_mle (id NUMBER);", want: []string{braces, "CREATE TABLE after_mle (id NUMBER)"}},
		{name: "PURE and quotes inside the code", sql: quotes + "\nCREATE TABLE t (id NUMBER);", want: []string{quotes, "CREATE TABLE t (id NUMBER)"}},
		{name: "a word as the delimiter", sql: word + "\nCREATE TABLE t (id NUMBER);", want: []string{word, "CREATE TABLE t (id NUMBER)"}},
		{name: "a comment and mixed brackets", sql: mixed + "\nCREATE TABLE t (id NUMBER);", want: []string{mixed, "CREATE TABLE t (id NUMBER)"}},
		{name: "in a package body", sql: packageBody + "\nCREATE TABLE t (id NUMBER);", want: []string{packageBody, "CREATE TABLE t (id NUMBER)"}},
		{name: "ended by a terminator line", sql: braces + "\n/\nCREATE TABLE t (id NUMBER);", want: []string{braces, "CREATE TABLE t (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitSourceStatements_KeepsInlineMLECodeWhole cuts the source text where
// the executable split cuts it, so the code of an inline call spec stays in
// the call spec's text.
func TestSplitSourceStatements_KeepsInlineMLECodeWhole(t *testing.T) {
	c := qt.New(t)
	const function = "CREATE FUNCTION mle_f RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT {{ let s = 'a;'; return 1; }};"

	got := sqlutil.SplitSourceStatements(function+"\nDROP TABLE t;\n", platform.Oracle)

	c.Assert(got, qt.DeepEquals, []sqlutil.SourceStatement{
		{Text: function, Terminated: true},
		{Text: "DROP TABLE t;", Terminated: true},
	})
}

// TestSplitStatementsWithComments_KeepsAnOracleAnonymousBlockWhole cuts top-level
// anonymous blocks, which start with BEGIN, or with DECLARE and a declaration
// section, and end at the semicolon after their outermost END or at a `/`
// line. The semicolon after the END is the block's own. Cut at every
// semicolon, the block became statements Oracle refuses one by one.
func TestSplitStatementsWithComments_KeepsAnOracleAnonymousBlockWhole(t *testing.T) {
	const begin = "BEGIN\n  INSERT INTO anon_t VALUES (1);\n  INSERT INTO anon_t VALUES (2);\nEND;"
	const declare = "DECLARE\n  n NUMBER := 3;\n  PROCEDURE p IS BEGIN NULL; END;\nBEGIN\n  p;\n  INSERT INTO anon_t VALUES (n);\nEND;"
	const nested = "BEGIN\n  BEGIN\n    NULL;\n  EXCEPTION WHEN OTHERS THEN NULL;\n  END;\n  IF 1 = 1 THEN NULL; END IF;\nEND;"
	const refresh = "BEGIN DBMS_MVIEW.REFRESH('MV'); END;"
	const declareLabels = "<<outer_block>> <<inner_block>>\nDECLARE\n  n NUMBER := 3;\nBEGIN\n  INSERT INTO anon_t VALUES (n);\nEND inner_block;"
	const labeled = "<<main>>\nDECLARE\n  x NUMBER := 5;\nBEGIN\n  UPDATE t SET n = main.x;\nEND main;"
	const labels = "<<a>> <<\"B\">>\nBEGIN\n  UPDATE t SET n = 1;\n  UPDATE t SET n = 2;\nEND \"B\";"
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{name: "BEGIN", sql: begin + "\nCREATE TABLE after_anon (id NUMBER);", want: []string{begin, "CREATE TABLE after_anon (id NUMBER)"}},
		{name: "BEGIN and a terminator line", sql: begin + "\n/\nCREATE TABLE t (id NUMBER);", want: []string{begin, "CREATE TABLE t (id NUMBER)"}},
		{name: "DECLARE", sql: declare + "\nCREATE TABLE t (id NUMBER);", want: []string{declare, "CREATE TABLE t (id NUMBER)"}},
		{name: "a nested block", sql: nested + "\nCREATE TABLE t (id NUMBER);", want: []string{nested, "CREATE TABLE t (id NUMBER)"}},
		{name: "two labels before DECLARE", sql: declareLabels + "\n/\nCREATE TABLE t (id NUMBER);", want: []string{declareLabels, "CREATE TABLE t (id NUMBER)"}},
		{name: "the refresh Ptah renders", sql: refresh + "\nDROP TABLE t;", want: []string{refresh, "DROP TABLE t"}},
		{name: "a label", sql: labeled + "\n/\nCREATE TABLE z (id NUMBER);", want: []string{labeled, "CREATE TABLE z (id NUMBER)"}},
		{name: "two labels", sql: labels + "\nCREATE TABLE z (id NUMBER);", want: []string{labels, "CREATE TABLE z (id NUMBER)"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlutil.SplitStatementsWithCommentsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitStatementsWithComments_AnonymousBlocksAreOracleOnly cuts the same block on
// PostgreSQL, where BEGIN opens a transaction and each statement ends at its
// semicolon.
func TestSplitStatementsWithComments_AnonymousBlocksAreOracleOnly(t *testing.T) {
	c := qt.New(t)
	c.Assert(sqlutil.SplitStatementsWithCommentsForDialect("BEGIN;\nINSERT INTO t VALUES (1);\nEND;", platform.Postgres), qt.DeepEquals,
		[]string{"BEGIN", "INSERT INTO t VALUES (1)", "END"})
}

// TestVerifyUnitsTerminated_RefusesUnclosedOracleShapes refuses a script that
// ends inside inline MLE code or inside an anonymous block, and quotes the
// unit's first line once, without the semicolon it may end in.
func TestVerifyUnitsTerminated_RefusesUnclosedOracleShapes(t *testing.T) {
	tests := []struct {
		name, sql, wantErr string
	}{
		{
			name:    "inline code without its closing delimiter",
			sql:     "CREATE FUNCTION mle_f RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT {{ return 1; };\nCREATE TABLE t (id NUMBER);\n",
			wantErr: `the script ends inside a PL/SQL unit: CREATE FUNCTION mle_f RETURN NUMBER AS MLE LANGUAGE JAVASCRIPT {{ return 1; }; complete`,
		},
		{
			name:    "an anonymous block without its END",
			sql:     "BEGIN\n  INSERT INTO t VALUES (1);\n",
			wantErr: `the script ends inside a PL/SQL unit: BEGIN; complete`,
		},
		{
			name:    "a labeled block without its END",
			sql:     "<<main>>\nDECLARE\n  x NUMBER := 5;\nBEGIN\n  UPDATE t SET n = main.x;\n",
			wantErr: `the script ends inside a PL/SQL unit: <<main>>; complete`,
		},
		{
			name:    "an anonymous block below a comment",
			sql:     "-- Fill the table.\nBEGIN\n  INSERT INTO t VALUES (1);\n",
			wantErr: `the script ends inside a PL/SQL unit: BEGIN; complete`,
		},
		{
			name: "a unit whose first line ends in a semicolon",
			sql: "CREATE TABLE before_open (id NUMBER);\nCREATE OR REPLACE PACKAGE BODY plu_open AS FUNCTION jf RETURN NUMBER AS LANGUAGE JAVA " +
				"NAME 'X.f() return int';\n  PROCEDURE p IS\n  BEGIN\n    NULL;\n  END;\n",
			wantErr: `the script ends inside a PL/SQL unit: CREATE OR REPLACE PACKAGE BODY plu_open AS FUNCTION jf RETURN NUMBER AS LANGUAGE ` +
				`JAVA NAME 'X.f() return int'; complete the unit and end it with a semicolon, or with a line holding only /`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := sqlutil.VerifyUnitsTerminated(test.sql, platform.Oracle)

			c.Assert(err, qt.ErrorIs, sqlutil.ErrUnterminatedUnit)
			c.Assert(err, qt.ErrorMatches, regexp.QuoteMeta(test.wantErr)+".*")
		})
	}
}
