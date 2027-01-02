package mssql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
	"ptah.run/engine/builtin/internal/dialects/mssql"
)

func TestRenderer_IndexPartDirection(t *testing.T) {
	c := qt.New(t)
	index := ast.NewIndex("idx_users_lookup", "dbo.users", "email", "status").
		SetParts([]ast.IndexPart{
			{Name: "email", Desc: true},
			{Name: "status"},
		})

	sql, err := mssql.New().Render(index)

	c.Assert(err, qt.IsNil)
	c.Assert(
		sql,
		qt.Equals,
		"CREATE INDEX [idx_users_lookup] ON [dbo].[users] ([email] DESC, [status]);\n",
	)
}

// SQL Server indexes columns alone. Measured on SQL Server 2025, an expression
// among the keys answers Msg 16216, so the render refuses the index and names
// the computed column that holds the expression.
func TestCreateIndex_ExpressionKey_FailurePath(t *testing.T) {
	c := qt.New(t)
	index := &ast.IndexNode{Name: "i", Table: "t", Parts: []ast.IndexPart{{Name: "id"}, {Expr: "upper(s)"}}}

	sql, err := builtin.RenderSQL("sqlserver", index)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `(?s).*index "i" has the key upper\(s\), and SQL Server indexes columns alone; `+
		`declare a computed column of that expression and index the column.*`)
	c.Assert(sql, qt.Equals, "")
}
