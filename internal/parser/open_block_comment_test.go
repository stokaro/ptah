package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/parser"
)

// A document that ends inside a block comment on a dialect whose comments
// nest is refused: a glob such as logs/*.csv inside a comment opens a comment
// of its own, and every statement after it is comment text, so a read would
// return a schema without them.
func TestParseOpenBlockComment_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "ClickHouse",
			dialect: platform.ClickHouse,
			sql: "CREATE TABLE a (id UInt64) ENGINE = Memory;\n/* backfill from logs/*.csv */\n" +
				"CREATE TABLE b (id UInt64) ENGINE = Memory;",
			wantErr: `the script ends inside a block comment that begins at line 2, column 1: .*`,
		},
		{
			name:    "PostgreSQL",
			dialect: platform.Postgres,
			sql:     "/* load logs/*.csv */\nCREATE TABLE a (id int);",
			wantErr: `the script ends inside a block comment that begins at line 1, column 1: .*`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			statements, err := parser.NewParser(test.sql, parser.WithDialect(test.dialect)).Parse()
			c.Assert(err, qt.ErrorIs, sqlutil.ErrUnterminatedComment)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}

// A glob in a comment reads as comment text where comments do not nest, and
// the statements after it are read.
func TestParseOpenBlockComment_HappyPath(t *testing.T) {
	c := qt.New(t)
	statements, err := parser.NewParser("/* load logs/*.csv */\nCREATE TABLE a (id int);\nCREATE TABLE b (id int);",
		parser.WithDialect(platform.MySQL)).Parse()
	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 2)
}
