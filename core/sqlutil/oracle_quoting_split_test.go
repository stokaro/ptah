package sqlutil_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
)

// TestSplitSQLStatements_ReadsAnOracleAlternativeQuotedLiteralWhole cuts
// Oracle scripts whose q'...' literals hold a semicolon and an apostrophe.
// Oracle ends such a literal at its delimiter's closing form and a quote, so
// the semicolon inside ends nothing and the apostrophe opens no string.
func TestSplitSQLStatements_ReadsAnOracleAlternativeQuotedLiteralWhole(t *testing.T) {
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
			c.Assert(sqlutil.SplitSQLStatementsForDialect(test.sql, platform.Oracle), qt.DeepEquals, test.want)
		})
	}
}

// TestSplitSQLStatements_AlternativeQuotingIsOracleOnly cuts text on
// PostgreSQL, where q is a name and each apostrophe opens or closes an
// ordinary string, so the one inside the brackets leaves the rest of the
// script inside a string, as PostgreSQL reads it.
func TestSplitSQLStatements_AlternativeQuotingIsOracleOnly(t *testing.T) {
	c := qt.New(t)
	const script = "SELECT q'[it's]' AS x;\nSELECT 'y';"

	got := sqlutil.SplitSQLStatementsForDialect(script, platform.Postgres)

	c.Assert(got, qt.DeepEquals, []string{script})
}
