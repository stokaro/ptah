package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
)

// On a dialect whose grammar states element access, an index in brackets
// after an operand belongs to the default: ClickHouse 24.10 and 26.11 store
// `DEFAULT [1, 2][1]` and print it as written. The index may follow any
// operand, more than one may follow, and an operator may follow the last; a
// clause after it is the column's. A sign may stand before an indexed array
// literal, which 24.10 and 26.11 print as `-([1, 2][1])`.
func TestParse_ElementAccessDefault_HappyPath(t *testing.T) {
	rows := []struct {
		name           string
		column         string
		wantExpression string
	}{
		{name: "an index after an array literal", column: "n Int32 DEFAULT [1, 2][1]", wantExpression: "[1, 2][1]"},
		{name: "an index after a column", column: "n Int32 DEFAULT tags[1]", wantExpression: "tags[1]"},
		{name: "an index after a call", column: "n Int32 DEFAULT array(1, 2)[2]", wantExpression: "array(1, 2)[2]"},
		{name: "an index after a group", column: "n Int32 DEFAULT ([[1, 2], [3]][1])[2]", wantExpression: "([[1, 2], [3]][1])[2]"},
		{name: "two indexes", column: "n Int32 DEFAULT [[1, 2], [3]][1][2]", wantExpression: "[[1, 2], [3]][1][2]"},
		{name: "an operator after the index", column: "n Int32 DEFAULT [1, 2][1] + 1", wantExpression: "[1, 2][1] + 1"},
		{name: "an index after an operator", column: "n Int32 DEFAULT 1 + tags[1]", wantExpression: "1 + tags[1]"},
		{name: "an expression as the index", column: "n Int32 DEFAULT [1, 2][length(tags)]", wantExpression: "[1, 2][length(tags)]"},
		{name: "a clause after the index", column: "n Int32 DEFAULT [1, 2][1] COMMENT 'x'", wantExpression: "[1, 2][1]"},
		{name: "a sign before an indexed literal", column: "n Int32 DEFAULT -[1, 2][1]", wantExpression: "-[1, 2][1]"},
		{name: "a sign before an indexed column", column: "n Int32 DEFAULT -tags[1]", wantExpression: "-tags[1]"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, platform.ClickHouse,
				"CREATE TABLE t (id UInt64, tags Array(Int32), "+row.column+", z UInt8) ENGINE = MergeTree ORDER BY id;")

			c.Assert(err, qt.IsNil)
			table, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
			c.Assert(table.Columns, qt.HasLen, 4)
			c.Assert(table.Columns[2].Default, qt.IsNotNil)
			c.Assert(table.Columns[2].Default.Expression, qt.Equals, row.wantExpression)
			c.Assert(table.Columns[3].Name, qt.Equals, "z")
		})
	}
}

// A computed column reads an indexed expression as a DEFAULT does.
func TestParse_ElementAccessComputed_HappyPath(t *testing.T) {
	c := qt.New(t)

	statements, err := parseDialect(c, platform.ClickHouse,
		"CREATE TABLE t (id UInt64, tags Array(Int32), first Int32 ALIAS tags[1], z UInt8) ENGINE = MergeTree ORDER BY id;")

	c.Assert(err, qt.IsNil)
	table, ok := statements.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
	c.Assert(table.Columns, qt.HasLen, 4)
	c.Assert(table.Columns[2].GeneratedKind, qt.Equals, "ALIAS")
	c.Assert(table.Columns[2].GeneratedExpression, qt.Equals, "tags[1]")
}

// A dialect whose grammar states no element access ends the default before
// the bracket, so the table refuses the bracket as the next element. An index
// that does not close is refused at its bracket.
func TestParse_ElementAccessDefault_FailurePath(t *testing.T) {
	rows := []struct {
		name    string
		dialect string
		sql     string
		wantErr string
	}{
		{
			name:    "PostgreSQL",
			dialect: platform.Postgres,
			sql:     "CREATE TABLE t (id integer, n integer DEFAULT f(1)[1]);",
			wantErr: `line 1, column 51: expected ',' or '\)' after table element`,
		},
		{
			name:    "MySQL",
			dialect: platform.MySQL,
			sql:     "CREATE TABLE t (id integer, n integer DEFAULT f(1)[1]);",
			wantErr: `line 1, column 51: expected ',' or '\)' after table element`,
		},
		{
			name:    "an index the statement ends in",
			dialect: platform.ClickHouse,
			sql:     "CREATE TABLE t (id UInt64, n Int32 DEFAULT [1, 2][1",
			wantErr: `line 1, column 50: expected default value: unterminated DEFAULT expression`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseDialect(c, row.dialect, row.sql)

			c.Assert(err, qt.ErrorMatches, row.wantErr)
			c.Assert(statements, qt.IsNil)
		})
	}
}
