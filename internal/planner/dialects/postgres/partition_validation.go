package postgres

import (
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/dialect/postgres/pgtable"
)

// requirePartitionForeignKeyValidation marks additions that cannot be
// rewritten as NOT VALID. PostgreSQL 16 accepts that form for CHECK on a
// partitioned parent, but refuses it for FOREIGN KEY.
func requirePartitionForeignKeyValidation(nodes []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics) {
	parents := make(map[string]bool)
	for _, table := range diff.DeclaredTables {
		if _, present, _ := pgtable.PartitionOf(table.Facets); present {
			parents[semantics.QualifiedTableIdentityKey(table.QualifiedName())] = true
		}
	}
	for _, table := range diff.TablesModified {
		if table.Current.Table.Partitioned {
			parents[semantics.QualifiedTableIdentityKey(table.TableName)] = true
		}
	}
	for _, node := range nodes {
		if table, ok := node.(*ast.CreateTableNode); ok {
			if _, present, _ := pgtable.PartitionOf(table.Facets); present {
				parents[semantics.QualifiedTableIdentityKey(table.Name)] = true
			}
		}
	}
	for _, node := range nodes {
		alter, ok := node.(*ast.AlterTableNode)
		if !ok || !parents[semantics.QualifiedTableIdentityKey(alter.Name)] {
			continue
		}
		for _, operation := range alter.Operations {
			if add, ok := operation.(*ast.AddConstraintOperation); ok && add.Constraint != nil && add.Constraint.Type == ast.ForeignKeyConstraint {
				add.ValidateOnAdd = true
			}
		}
	}
}
