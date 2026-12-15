package builtin

import (
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/mssqlkey"
)

// clusteredIndexLayout reserves the clustered slot of fresh SQL Server
// tables whose standalone clustered index follows CREATE TABLE.
func clusteredIndexLayout(database schemamodel.Database, dialect string, identifiers identifier.Semantics) func(ast.Node) {
	if dialect != platform.SQLServer {
		return func(ast.Node) {}
	}
	semantics := identifiers.Normalize(dialect)
	tables := make(map[string]bool)
	for i, owner := range database.IndexOwners() {
		if strings.EqualFold(database.Indexes[i].Type, mssqlkey.Clustered) {
			tables[semantics.QualifiedTableIdentityKey(owner)] = true
		}
	}
	return func(node ast.Node) {
		if table, ok := node.(*ast.CreateTableNode); ok && tables[semantics.QualifiedTableIdentityKey(table.Name)] {
			mssqlkey.KeepClusteredIndexSlot(table)
		}
	}
}
