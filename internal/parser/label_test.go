package parser_test

import (
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// TestParser_RefusesATransactSQLLabelAsUnread reads a label, a word and one
// colon, at the start of a SQL Server statement. SQL Server has the statement,
// so the refusal says the parser does not read it, not that no engine has it
// (stokaro/ptah#7079).
func TestParser_RefusesATransactSQLLabelAsUnread(t *testing.T) {
	tests := []struct {
		name string
		sql  string
	}{
		{name: "a label before a statement", sql: "done:\nSELECT 1;"},
		{name: "a label alone", sql: "done:"},
		{name: "a label with a space before its colon", sql: "again :\nSELECT 1;"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := parser.NewParser(test.sql, parser.WithDialect(platform.SQLServer)).Parse()

			_, unknown := errors.AsType[*parser.UnknownStatementError](err)
			c.Assert(err, qt.ErrorMatches, `.*unsupported SQL statement: (DONE|AGAIN)`)
			c.Assert(unknown, qt.IsFalse)
		})
	}
}

// TestParser_RefusesAWordWithNoLabelAsUnknown reads the controls: the same
// word on a dialect whose text is not T-SQL, a word with no colon, and a word
// with two, which is a scope qualifier and opens no statement. Each is
// refused as opening words no engine has.
func TestParser_RefusesAWordWithNoLabelAsUnknown(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		dialect string
	}{
		{name: "a label on PostgreSQL", sql: "done:\nSELECT 1;", dialect: platform.Postgres},
		{name: "a word with no colon", sql: "done SELECT 1;", dialect: platform.SQLServer},
		{name: "a scope qualifier", sql: "done::x;", dialect: platform.SQLServer},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()

			refusal, unknown := errors.AsType[*parser.UnknownStatementError](err)
			c.Assert(unknown, qt.IsTrue, qt.Commentf("%v", err))
			c.Assert(refusal.Head, qt.Equals, "DONE")
		})
	}
}
