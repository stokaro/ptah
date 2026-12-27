package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
)

func TestRenderSQL_RefusesToDropStoredExpressionOnPostgres12(t *testing.T) {
	c := qt.New(t)
	node := &ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{
		&ast.AlterColumnOperation{ColumnName: "g", Action: ast.AlterColumnDropExpression},
	}}
	sql, err := builtin.RenderSQLWithCapabilities(platform.Postgres, capability.Postgres12(), node)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Check(err.Error(), qt.Contains, "DROP EXPRESSION")
	c.Check(sql, qt.Equals, "")
}
