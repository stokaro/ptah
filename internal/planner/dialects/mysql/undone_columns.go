package mysql

import (
	"cmp"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/modelast"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/sqlservername"
	"ptah.run/internal/tableref"
)

// dropAddedColumns drops the columns of tableDiff on SQL Server, where the
// migration that is rolled back added them
// ([difftypes.TableDiff.UndoesAddedColumns]).
//
// SQL Server refuses to drop a column a constraint reads, with Msg 5074, and
// takes none away with the column. What the migration put on the column with a
// statement of its own, an index or a named constraint, the rollback removes
// before the columns. This removes what ADD COLUMN wrote beside it: the default,
// the primary key, UNIQUE and the CHECK. A default and a UNIQUE have names the
// server chose, so each is found when the statement runs.
//
// A computed column goes before the columns, since it may read one of them, and
// the rest go in the reverse of the order they were added in.
func (p *Planner) dropAddedColumns(diff *difftypes.SchemaDiff, tableDiff *difftypes.TableDiff, semantics identifier.Semantics) []ast.Node {
	removed := slices.Clone(tableDiff.ColumnsRemoved)
	slices.Reverse(removed)
	slices.SortStableFunc(removed, func(a, b schemamodel.Field) int {
		return cmp.Compare(computedLast(a), computedLast(b))
	})
	var nodes []ast.Node
	for _, field := range removed {
		column := modelast.FromField(field, diff.DeclaredUserTypes.Enums, p.targetDialect())
		var operations []ast.AlterOperation
		if column.Default != nil {
			operations = append(operations, &ast.AlterColumnOperation{ColumnName: column.Name, Action: ast.AlterColumnDropDefault})
		}
		dropped := func(kind string) bool {
			return removesColumnConstraint(diff, tableDiff.TableName, column.Name, kind, semantics)
		}
		switch {
		case column.Primary && !dropped("PRIMARY KEY"):
			operations = append(operations, &ast.DropConstraintOperation{
				ConstraintName: sqlservername.PrimaryKey(tableLeaf(tableDiff.TableName)), PrimaryKey: true,
			})
		case column.Unique && !dropped("UNIQUE"):
			operations = append(operations, &ast.DropConstraintOperation{GeneratedName: true, Unique: true, Columns: []string{column.Name}})
		}
		if column.Check != "" {
			operations = append(operations, &ast.DropConstraintOperation{
				ConstraintName: cmp.Or(column.CheckName, tableLeaf(tableDiff.TableName)+"_"+column.Name+"_check"), Check: true,
			})
		}
		for _, operation := range append(operations, &ast.DropColumnOperation{ColumnName: column.Name}) {
			nodes = append(nodes, &ast.AlterTableNode{Name: tableDiff.TableName, Operations: []ast.AlterOperation{operation}})
		}
		nodes = append(nodes, droppedColumnWarning(tableDiff.TableName, column.Name))
	}
	return nodes
}

// computedLast orders a computed column before a column that holds a value.
func computedLast(field schemamodel.Field) int {
	if field.GeneratedExpression != "" {
		return 0
	}
	return 1
}

// removesColumnConstraint reports whether diff removes a constraint of kind on
// column alone with a statement of its own.
func removesColumnConstraint(diff *difftypes.SchemaDiff, table, column, kind string, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(diff.ConstraintsRemoved, func(removed difftypes.ConstraintRemovalInfo) bool {
		return removed.Type == kind && len(removed.Columns) == 1 && objectlookup.Same(removed.TableName, table, semantics) &&
			semantics.ColumnIdentityKey(removed.Columns[0]) == semantics.ColumnIdentityKey(column)
	})
}

// tableLeaf is the name of a table without its schema.
func tableLeaf(table string) string {
	if ref, ok := tableref.Parse(table); ok {
		return ref.Name
	}
	return table
}
