package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/internal/parser"
)

// TestParse_GuardedIndex reads the guarded index the SQL Server renderer
// writes as the index node with IF NOT EXISTS, so a consumer that renders the
// node again writes the guard back.
func TestParse_GuardedIndex(t *testing.T) {
	c := qt.New(t)
	sql := "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'child_note' AND object_id = OBJECT_ID('app.child'))\n" +
		"CREATE UNIQUE INDEX [child_note] ON [app].[child] ([note]);\nGO\n"

	statements, err := parser.NewParser(sql, parser.WithDialect(platform.SQLServer)).Parse()

	c.Assert(err, qt.IsNil)
	c.Assert(statements.Statements, qt.HasLen, 1)
	index, ok := statements.Statements[0].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(index.IfNotExists, qt.IsTrue)
	c.Assert(index.Unique, qt.IsTrue)
}
