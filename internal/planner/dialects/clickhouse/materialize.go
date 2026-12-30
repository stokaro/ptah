package clickhouse

import (
	"context"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/internal/chpolicy"
)

// materializeIndexes follows the final schedule. Both the common key planner
// and the settings planner can add an index, but only one emits its ADD.
func materializeIndexes(ctx context.Context, diff *difftypes.SchemaDiff, nodes []ast.Node) []ast.Node {
	policy := chpolicy.From(ctx)
	if !policy.MaterializeIndex && policy.Diagnostics == nil {
		return nodes
	}
	builder := objectidentity.NewBuilder(diff.EffectiveIdentifierSemantics(platform.ClickHouse))
	created := make(map[objectidentity.Key]bool)
	for _, table := range diff.TablesAdded {
		created[tableID(builder, table.Name).Key()] = true
	}
	var result []ast.Node
	afterAdd := func(table, name string) {
		if created[tableID(builder, table).Key()] {
			return
		}
		statement := "ALTER TABLE " + quoteTable(table) + " MATERIALIZE INDEX " + quoteIdentifier(name) + ";"
		if policy.MaterializeIndex {
			result = append(result, ast.NewRawSQL(statement))
			return
		}
		_, _ = fmt.Fprintf(policy.Diagnostics, "Warning: existing parts of %s are not indexed by %s. To index them, run %s\n", table, name, statement)
	}
	for _, node := range nodes {
		result = append(result, node)
		switch n := node.(type) {
		case *ast.IndexNode:
			afterAdd(n.Table, n.Name)
		case *ast.AlterTableNode:
			for _, op := range n.Operations {
				ext, ok := op.(*ast.ExtensionAlterOperation)
				if !ok {
					continue
				}
				if add, ok := ext.Payload.(*chast.AddSkippingIndex); ok {
					afterAdd(n.Name, add.Name)
				}
			}
		}
	}
	return result
}
