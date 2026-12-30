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
		if rebuildReadsRemovedColumn(diff, rebuild) {
			return nil, refuseSwap(target.Name, "the plan drops a column a rebuilt view reads")
		}
		for _, reader := range held {
			if reader.Name != target.Name && readsAny(reader.Body, []string{target.Name}, semantics) {
				return nil, refuseSwap(target.Name, reader.Name+" depends on this view")
			}
		}
		for _, table := range retypedColumns(diff) {
			for _, reader := range held {
				if reader.Name == target.Name && readsAny(reader.Body, []string{table.table}, semantics) {
					return nil, refuseSwap(target.Name, "the plan changes a column type on "+table.table)
				}
			}
		}
		var err error
		nodes, err = swapMaterializedRebuild(nodes, target.Name, semantics)
		if err != nil {
			return nil, err
		}
	}
	return nodes, nil
}

// swapMaterializedRebuild replaces the drop, create and index statements
// with one operation that fills the replacement before the name swap.
func swapMaterializedRebuild(nodes []ast.Node, name string, semantics identifier.Semantics) ([]ast.Node, error) {
	var create *ast.CreateMaterializedViewNode
	var drop *ast.DropMaterializedViewNode
	indexes := make([]*ast.IndexNode, 0)
	for _, node := range nodes {
		switch n := node.(type) {
		case *ast.CreateMaterializedViewNode:
			if sameObject(n.Name, name, semantics) {
				create = n
			}
		case *ast.DropMaterializedViewNode:
			if sameObject(n.Name, name, semantics) {
				drop = n
			}
		case *ast.IndexNode:
			if sameObject(n.Table, name, semantics) {
				if n.Concurrently {
					return nil, refuseSwap(name, "a concurrent index build cannot be part of the swap")
				}
				indexes = append(indexes, n)
			}
		}
	}
	if create == nil || drop == nil {
		return nil, refuseSwap(name, "the plan cannot isolate the rebuild")
	}
	create.SwapIndexes = indexes
	nodes = slices.DeleteFunc(nodes, func(node ast.Node) bool {
		index, ok := node.(*ast.IndexNode)
		return node == drop || ok && slices.Contains(indexes, index)
	})
	return nodes, nil
}

func refuseSwap(name, reason string) error {
	return fmt.Errorf("%w: cannot swap materialized view %s without blocking readers: %s. Split the changes or turn off materialized.lock_safe", ptaherr.ErrUnsupportedFeature, name, reason)
}
