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

// PostgreSQL 11 and older have no generated column, so a declared one is refused
// by name instead of rendered as a clause the server answers with a syntax
// error.
func TestRenderSQL_RefusesAGeneratedColumnOnPostgres11(t *testing.T) {
	c := qt.New(t)
	table := ast.NewCreateTable("t").
		AddColumn(ast.NewColumn("id", "int")).
		AddColumn(ast.NewColumn("doubled", "int").SetGenerated("STORED", "id * 2"))
	caps := capability.ForServerVersion(platform.Postgres, "PostgreSQL 11.22")

	sql, err := builtin.RenderSQLWithCapabilities(platform.Postgres, caps, table)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*postgres does not support generated columns; column "doubled" declares GENERATED ALWAYS AS`)
	c.Assert(sql, qt.Equals, "")
}
