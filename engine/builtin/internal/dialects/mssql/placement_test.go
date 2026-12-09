package mssql_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/schemaext"
	"ptah.run/engine/builtin/internal/dialects/mssql"
	"ptah.run/internal/mssqlplacement"
)

func TestRenderer_PlacementWritesTheOnClause(t *testing.T) {
	c := qt.New(t)
	table := ast.NewCreateTable("orders").AddColumn(ast.NewColumn("id", "INT").SetPrimary())
	table.Facets = mustDeclared(c, mssqlplacement.Placement{DataSpace: "fg_hot"})
	index := ast.NewIndex("ix_orders_id", "orders", "id")
	index.Facets = mustDeclared(c, mssqlplacement.Placement{DataSpace: "ps_orders", Column: "id"})

	sql, err := mssql.New().Render(table)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "CREATE TABLE [orders] (\n  [id] INT CONSTRAINT [orders_pkey] PRIMARY KEY\n) ON [fg_hot];\n")

	sql, err = mssql.New().Render(index)
	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Contains, "CREATE INDEX [ix_orders_id] ON [orders] ([id]) ON [ps_orders]([id]);")
}

func TestRenderer_NoPlacementWritesNoOnClause(t *testing.T) {
	c := qt.New(t)
	table := ast.NewCreateTable("orders").AddColumn(ast.NewColumn("id", "INT").SetPrimary())

	sql, err := mssql.New().Render(table)

	c.Assert(err, qt.IsNil)
	c.Assert(sql, qt.Equals, "CREATE TABLE [orders] (\n  [id] INT CONSTRAINT [orders_pkey] PRIMARY KEY\n);\n")
}

func mustDeclared(c *qt.C, placement mssqlplacement.Placement) schemaext.Facets {
	c.Helper()
	facets, err := mssqlplacement.Declared(placement)
	c.Assert(err, qt.IsNil)
	return facets
}
