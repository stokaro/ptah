package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// A comment inside a type is no part of it: ClickHouse reports none, and a line
// comment kept in the text would comment out the rest of a statement that
// writes the type on one line.
func TestParseColumnType_LeavesCommentsOut(t *testing.T) {
	tests := []struct {
		name, column, want string
	}{
		{name: "a line comment", column: "tags Nested(name String, -- the name\n value UInt32)", want: "Nested(name String,  \n value UInt32)"},
		{name: "a block comment", column: "e Enum8('a' = 1, /* two */ 'b' = 2)", want: "Enum8('a' = 1,   'b' = 2)"},
		{name: "a comment between words", column: "a Array(Nullable/* x */(String))", want: "Array(Nullable (String))"},
		{name: "the marker inside a string", column: "e Enum8('--' = 1, '/*' = 2)", want: "Enum8('--' = 1, '/*' = 2)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(
				"CREATE TABLE t ("+test.column+") ENGINE = MergeTree ORDER BY tuple()",
				parser.WithDialect(platform.ClickHouse),
			).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			c.Assert(statements.Statements[0].(*ast.CreateTableNode).Columns[0].Type, qt.Equals, test.want)
		})
	}
}

// SQLite stores the text of a type as written and reads the affinity of the
// column from it, also from a comment, so the comment stays.
func TestParseColumnType_KeepsACommentTheEngineStores(t *testing.T) {
	c := qt.New(t)

	statements, err := parser.NewParser(
		"CREATE TABLE t (a DECIMAL(10 /* digits before the point */, 2))",
		parser.WithDialect(platform.SQLite),
	).Parse()

	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	c.Assert(statements.Statements[0].(*ast.CreateTableNode).Columns[0].Type, qt.Equals, "DECIMAL(10 /* digits before the point */, 2)")
}
