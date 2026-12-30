package postgres

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
)

// planMaterializedSwaps folds the old drop and every rebuilt or added
// index into the replacement. The rest of the rebuild still restores
// comments, ownership and privileges on the final name.
func planMaterializedSwaps(nodes []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics) ([]ast.Node, error) {
	targets := modifiedMaterializedViews(diff)
	if len(targets) == 0 {
		return nodes, nil
	}
	rebuild := planViewRebuild(diff)
	held := heldDefinitions(diff, rebuild.dropped())
	for _, target := range targets {
		refuse := func(reason string) error {
			return fmt.Errorf("%w: cannot swap materialized view %s without blocking readers: %s. Split the changes or turn off materialized.lock_safe", ptaherr.ErrUnsupportedFeature, target.Name, reason)
		}
		if rebuildReadsRemovedColumn(diff, rebuild) {
			return nil, refuse("the plan drops a column a rebuilt view reads")
		}
		for _, reader := range held {
			if reader.Name != target.Name && readsAny(reader.Body, []string{target.Name}, semantics) {
				return nil, refuse(reader.Name + " depends on this view")
			}
		}
		for _, table := range retypedColumns(diff) {
			for _, reader := range held {
				if reader.Name == target.Name && readsAny(reader.Body, []string{table.table}, semantics) {
					return nil, refuse("the plan changes a column type on " + table.table)
				}
			}
		}
		var create *ast.CreateMaterializedViewNode
		var drop *ast.DropMaterializedViewNode
		indexes := make([]*ast.IndexNode, 0)
		for _, node := range nodes {
			switch n := node.(type) {
			case *ast.CreateMaterializedViewNode:
				if sameObject(n.Name, target.Name, semantics) {
					create = n
				}
			case *ast.DropMaterializedViewNode:
				if sameObject(n.Name, target.Name, semantics) {
					drop = n
				}
			case *ast.IndexNode:
				if sameObject(n.Table, target.Name, semantics) {
					if n.Concurrently {
						return nil, refuse("a concurrent index build cannot be part of the swap")
					}
					indexes = append(indexes, n)
				}
			}
		}
		if create == nil || drop == nil {
			return nil, refuse("the plan cannot isolate the rebuild")
		}
		create.SwapIndexes = indexes
		nodes = slices.DeleteFunc(nodes, func(node ast.Node) bool {
			index, ok := node.(*ast.IndexNode)
			return node == drop || ok && slices.Contains(indexes, index)
		})
	}
	return nodes, nil
}
