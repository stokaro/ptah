package chsource_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/parser"
)

// SHOW CREATE TABLE places projections beside columns and indexes. The parser
// must preserve each query without manufacturing a column named PROJECTION.
func TestSQLProjection(t *testing.T) {
	for _, test := range []struct{ name, element string }{
		{name: "a projection with ORDER BY", element: "PROJECTION p (SELECT v ORDER BY v)"},
		{name: "a projection with GROUP BY", element: "PROJECTION totals (SELECT id, sum(v) GROUP BY id)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			sql := "CREATE TABLE t (id Int32, v Int32, " + test.element + ") ENGINE = MergeTree ORDER BY id;"

			statements, err := parser.NewParser(sql, parser.WithDialect("clickhouse"), parser.WithSQL(builtintest.Runtime().SQL())).Parse()

			c.Assert(err, qt.IsNil)
			c.Assert(statements.Statements, qt.HasLen, 1)
			node, ok := statements.Statements[0].(*ast.CreateTableNode)
			c.Assert(ok, qt.IsTrue)
			c.Assert(node.Projections, qt.HasLen, 1)
			c.Assert(node.Columns, qt.HasLen, 2)
			c.Assert(node.Indexes, qt.HasLen, 0)
			c.Assert("PROJECTION "+node.Projections[0].Name+" "+node.Projections[0].Definition, qt.Equals, test.element)
		})
	}
}
