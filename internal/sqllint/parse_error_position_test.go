package sqllint_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqllint"
)

// notRead opens the message of a statement the parser could not tell from valid SQL.
const notRead = "the SQL parser does not read this statement, which a server may still accept: "

// openComment and openCommentRemedy surround the position in the message of a
// file that ends inside a block comment.
const (
	openComment       = "the script ends inside a block comment that begins at "
	openCommentRemedy = ": each /* inside a block comment opens a comment that needs a */ of its own, " +
		"so the statements after it are comment text; close it, or take the /* out"
)

// lineCommentCarriageReturn and lineCommentRemedy surround the position in the
// message of a file whose line comment holds a carriage return no line feed
// follows.
const (
	lineCommentCarriageReturn = "a line comment holds a carriage return that no line feed follows at "
	lineCommentRemedy         = ": the server reads the text after it as part of the comment, up to the next line feed, " +
		"so the statements there do not run; end the line with a line feed"
)

// A statement the parser refuses is reported at its place in the file, though the
// parser read the statement alone, and the finding's message is the reason: the
// position the finding states is the only one a reader sees.
func TestParseError_ReportsThePlaceInTheFile(t *testing.T) {
	tests := []struct {
		name       string
		dialect    string
		sql        string
		wantLine   int
		wantColumn int
		wantRule   string
		wantText   string
	}{
		{
			name:       "the first statement",
			dialect:    platform.Postgres,
			sql:        "CREATE TABLE b BOGUS;",
			wantLine:   1,
			wantColumn: 16,
			wantRule:   sqllint.RuleUnsupportedStatement,
			wantText:   notRead + "unsupported table option: BOGUS",
		},
		{
			name:       "a statement after one with a multi-line body",
			dialect:    platform.Postgres,
			sql:        "CREATE TABLE a (\n  id INTEGER PRIMARY KEY,\n  note TEXT DEFAULT 'one\ntwo'\n);\n\n/* a block\n   comment */\nCREATE TABLE b BOGUS;\n",
			wantLine:   9,
			wantColumn: 16,
			wantRule:   sqllint.RuleUnsupportedStatement,
			wantText:   notRead + "unsupported table option: BOGUS",
		},
		{
			name:       "CR line endings",
			dialect:    platform.Postgres,
			sql:        "CREATE TABLE a (\r  id INTEGER PRIMARY KEY\r);\rCREATE TABLE b BOGUS;\r",
			wantLine:   4,
			wantColumn: 16,
			wantRule:   sqllint.RuleUnsupportedStatement,
			wantText:   notRead + "unsupported table option: BOGUS",
		},
		{
			name:       "a multi-byte name and a tab",
			dialect:    platform.Postgres,
			sql:        "CREATE TABLE заказы\tBOGUS;",
			wantLine:   1,
			wantColumn: 21,
			wantRule:   sqllint.RuleUnsupportedStatement,
			wantText:   notRead + "unsupported table option: BOGUS",
		},
		{
			name:       "after a client delimiter directive",
			dialect:    platform.MySQL,
			sql:        "CREATE TABLE a (id INT PRIMARY KEY);\nDELIMITER $$\nCREATE TABLE c (id INT PRIMARY KEY)$$\nDELIMITER ;\nCREATE TABLE b BOGUS;\n",
			wantLine:   5,
			wantColumn: 16,
			wantRule:   sqllint.RuleUnsupportedStatement,
			wantText:   notRead + "unsupported table option: BOGUS",
		},
		{
			name:       "a syntax error",
			dialect:    platform.Postgres,
			sql:        "CREATE TABLE a (id INTEGER PRIMARY KEY);\nCREATE TABLE (id INTEGER);\n",
			wantLine:   2,
			wantColumn: 14,
			wantRule:   sqllint.RuleParseError,
			wantText:   "expected table name: expected identifier, got Operator",
		},
		{
			name:       "a block comment that swallows the statements after it",
			dialect:    platform.Postgres,
			sql:        "/* load logs/*.csv */\nCREATE TABLE a (id int);\nCREATE TABLE b (id int);",
			wantLine:   1,
			wantColumn: 1,
			wantRule:   sqllint.RuleParseError,
			wantText:   openComment + "line 1, column 1" + openCommentRemedy,
		},
		{
			name:       "a block comment after a statement on ClickHouse",
			dialect:    platform.ClickHouse,
			sql:        "CREATE TABLE a (id UInt64) ENGINE = Memory;\n  /* backfill logs/*.csv */\nCREATE TABLE b (id UInt64) ENGINE = Memory;",
			wantLine:   2,
			wantColumn: 3,
			wantRule:   sqllint.RuleParseError,
			wantText:   openComment + "line 2, column 3" + openCommentRemedy,
		},
		{
			name:       "a declaration after a SQL Server routine with no GO",
			dialect:    platform.SQLServer,
			sql:        "CREATE PROCEDURE p AS SET NOCOUNT ON; IF 1 = 1 BEGIN SELECT 1; END;\n  CREATE TABLE t (id int PRIMARY KEY);",
			wantLine:   2,
			wantColumn: 3,
			wantRule:   sqllint.RuleParseError,
			wantText: "line 2, column 3: cannot tell where the routine body ends: CREATE follows the END of a block that is not the " +
				"whole body, and no GO line follows. SQL Server reads it as part of the body; write GO where the body ends",
		},
		{
			name:       "a carriage return in a ClickHouse line comment",
			dialect:    platform.ClickHouse,
			sql:        "CREATE TABLE a (id UInt64) ENGINE = Memory;\n-- drop the old one\rDROP TABLE b;\r",
			wantLine:   2,
			wantColumn: 20,
			wantRule:   sqllint.RuleParseError,
			wantText:   lineCommentCarriageReturn + "line 2, column 20" + lineCommentRemedy,
		},
		{
			name:       "a carriage return in a MySQL line comment",
			dialect:    platform.MySQL,
			sql:        "CREATE TABLE a (id INT PRIMARY KEY);\n# drop the old one\rDROP TABLE b;\r",
			wantLine:   2,
			wantColumn: 19,
			wantRule:   sqllint.RuleParseError,
			wantText:   lineCommentCarriageReturn + "line 2, column 19" + lineCommentRemedy,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			findings := lintAs(c, test.dialect, test.sql, sqllint.Options{})

			index := slices.IndexFunc(findings, func(finding sqllint.Finding) bool { return finding.Rule == test.wantRule })
			c.Assert(index >= 0, qt.IsTrue, qt.Commentf("%v", findings))
			c.Assert(findings[index].Line, qt.Equals, test.wantLine)
			c.Assert(findings[index].Column, qt.Equals, test.wantColumn)
			c.Assert(findings[index].Message, qt.Equals, test.wantText)
		})
	}
}
