package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
)

// tableOf returns the one CREATE TABLE of statements.
func tableOf(c *qt.C, statements *ast.StatementList) *ast.CreateTableNode {
	c.Helper()
	c.Assert(statements.Statements, qt.HasLen, 1)
	table, ok := statements.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue, qt.Commentf("got %T", statements.Statements[0]))
	return table
}

// An expression the parser captures as written ends at its last token and
// holds no line comment, so the renderer that writes it back writes nothing
// that comments out the rest of the line: `ORDER BY id -- key` rendered as
// `ORDER BY (id -- key);` takes the semicolon, and a condition
// `v > 0 -- note` rendered as `CHECK (v > 0 -- note),` takes the closing
// parenthesis, which ClickHouse refuses with code 62.
func TestParse_CapturedExpressionDropsLineComments_HappyPath(t *testing.T) {
	head := "CREATE TABLE t (\n  id Int32,\n  v Int32,\n  w Int32,\n  ver UInt32,\n"
	rows := []struct {
		name, sql, option, want string
	}{
		{
			name: "a sort key", sql: head + "  CONSTRAINT c CHECK v > 0\n) ENGINE = MergeTree ORDER BY id -- sort key\n;",
			option: "ORDER_BY", want: "id",
		},
		{
			name: "engine arguments", sql: head + "  CONSTRAINT c CHECK v > 0\n) ENGINE = ReplacingMergeTree(ver -- version\n) ORDER BY id;",
			option: "ENGINE", want: "ReplacingMergeTree(ver)",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseAs("clickhouse", row.sql)

			c.Assert(err, qt.IsNil)
			c.Assert(tableOf(c, statements).Options[row.option], qt.Equals, row.want)
		})
	}
}

// A CHECK condition holds no line comment, written bare or in parentheses, on
// ClickHouse and on an engine whose grammar takes the condition only in
// parentheses.
func TestParse_CheckConditionDropsLineComments_HappyPath(t *testing.T) {
	rows := []struct {
		name, dialect, sql string
		want               []string
	}{
		{
			name: "a bare condition before a comma", dialect: "clickhouse",
			sql:  "CREATE TABLE t (id Int32, v Int32, w Int32, CONSTRAINT c CHECK v > 0 -- positive\n, CONSTRAINT d CHECK w > 0 -- too\n) ENGINE = MergeTree ORDER BY id;",
			want: []string{"c: v > 0", "d: w > 0"},
		},
		{
			name: "a bare condition over two lines", dialect: "clickhouse",
			sql:  "CREATE TABLE t (id Int32, v Int32, CONSTRAINT c CHECK v > 0 -- low\n  AND v < 100\n) ENGINE = MergeTree ORDER BY id;",
			want: []string{"c: v > 0 \n  AND v < 100"},
		},
		{
			name: "a parenthesized condition", dialect: "clickhouse",
			sql:  "CREATE TABLE t (id Int32, v Int32, CONSTRAINT c CHECK (v > 0 -- positive\n  )\n) ENGINE = MergeTree ORDER BY id;",
			want: []string{"c: v > 0"},
		},
		{
			name: "a parenthesized condition on PostgreSQL", dialect: "postgres",
			sql:  "CREATE TABLE t (id int, v int, CONSTRAINT c CHECK (v > 0 -- positive\n));",
			want: []string{"c: v > 0 \n"},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parseAs(row.dialect, row.sql)

			c.Assert(err, qt.IsNil)
			c.Assert(checkConditions(c, statements), qt.DeepEquals, row.want)
		})
	}
}
