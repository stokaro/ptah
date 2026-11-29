package chsource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/parser"
)

// A skipping index's expression ends at its last token and holds no line
// comment: written back as `INDEX i v -- note TYPE minmax`, the comment would
// take the TYPE with it.
func TestSQLSkippingIndexDropsLineComments_HappyPath(t *testing.T) {
	c := qt.New(t)
	sql := "CREATE TABLE t (\n  id Int32,\n  v Int32,\n  INDEX i v -- note\n    TYPE minmax GRANULARITY 1\n) ENGINE = MergeTree ORDER BY id;"

	statements, err := parser.NewParser(sql, parser.WithDialect("clickhouse"), parser.WithSQL(builtintest.Runtime().SQL())).Parse()

	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	table, ok := statements.Statements[0].(*ast.CreateTableNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(table.Indexes, qt.HasLen, 1)
	c.Assert(table.Indexes[0].Columns, qt.DeepEquals, []string{"v"})
}
