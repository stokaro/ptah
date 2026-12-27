package generator

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
)

// withoutDroppedExpressions removes only the reverse operation for a
// DROP EXPRESSION. PostgreSQL accepts SET EXPRESSION on a generated column
// only. Replacing the plain column would discard values and its dependents.
func withoutDroppedExpressions(reverse *difftypes.SchemaDiff, forward []ast.Node) []string {
	dropped := make(map[tableMemberKey]bool)
	for _, node := range forward {
		table, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		for _, operation := range table.Operations {
			if column, ok := operation.(*ast.AlterColumnOperation); ok && column.Action == ast.AlterColumnDropExpression {
				dropped[tableMemberKey{table: table.Name, member: column.ColumnName}] = true
			}
		}
	}
	var notes []string
	for _, table := range reverse.TablesModified {
		for _, column := range table.ColumnsModified {
			if dropped[tableMemberKey{table: table.TableName, member: column.ColumnName}] {
				delete(column.Changes, "generated")
				notes = append(notes, fmt.Sprintf("this rollback keeps the column as ordinary data. To make it generated again, restore the generation expression of %s.%s by hand", table.TableName, column.ColumnName))
			}
		}
	}
	return notes
}
