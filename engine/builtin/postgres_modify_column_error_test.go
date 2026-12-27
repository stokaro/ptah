package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin"
)

func TestRenderSQLWithCapabilities_ModifyUnsupportedType(t *testing.T) {
	c := qt.New(t)
	op := &ast.ModifyColumnOperation{Column: &ast.ColumnNode{Name: "x", Type: "XML", Default: &ast.DefaultValue{Expression: "NULL"}}, PreviousType: "text", HasPreviousDefault: true, PreviousDefault: "NULL"}
	sql, err := builtin.RenderSQLWithCapabilities("cockroachdb", capability.ForDialect("cockroachdb"), &ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{op}})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(sql, qt.Equals, "")
}

func TestRenderSQLWithCapabilities_ModifyInvalidCollation(t *testing.T) {
	c := qt.New(t)
	op := &ast.ModifyColumnOperation{Column: &ast.ColumnNode{Name: "x", Type: "uuid", Collate: "\"C"}, PreviousType: "text", HasPreviousDefault: true, PreviousDefault: "NULL"}
	sql, err := builtin.RenderSQLWithCapabilities("postgres", capability.ForDialect("postgres"), &ast.AlterTableNode{Name: "t", Operations: []ast.AlterOperation{op}})
	c.Assert(err, qt.ErrorMatches, "(?s).*invalid collation name.*")
	c.Assert(sql, qt.Equals, "")
}
