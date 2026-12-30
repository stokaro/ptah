package postgres

import (
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/identifier"
	"ptah.run/dialect/postgres/pgtable"
	"ptah.run/internal/tableref"
)

// releasePartitionBounds leaves each old bound before its parent gains a
// new partition. Detaching a removed partition frees its bound while its
// destructive drop can stay after the drops of its readers.
func releasePartitionBounds(nodes []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []ast.Node {
	key := func(member *pgtable.PartitionMember) string {
		return semantics.QualifiedTableIdentityKey(tableref.Canonical(member.ParentSchema, member.Parent))
	}
	deadlines := partitionDeadlines(nodes, semantics, key)
	moved := make(map[int]bool)
	before := make(map[int][]ast.Node)
	for at, node := range nodes {
		if move := partitionMove(node); move != nil && move.Step == pgtable.PartitionDetach {
			parent := key((*pgtable.PartitionMember)(move.Change.Before))
			child := semantics.QualifiedTableIdentityKey(node.(*ast.AlterTableNode).Name)
			first := deadlines.detachAt(at, parent, child)
			if first < at {
				before[first] = append(before[first], node)
				moved[at] = true
			}
		}
	}
	for _, removal := range diff.TablesRemoved {
		member, present, _ := pgtable.PartitionMemberOf(removal.Current.Table.Facets)
		if !present {
			continue
		}
		if first, gains := deadlines.gain[key(member)]; gains {
			detach := &pgtable.MovePartition{Step: pgtable.PartitionDetach, Change: pgtable.PartitionMemberChange{Before: (*pgtable.ObservedPartitionMember)(member)}}
			operation := &ast.ExtensionAlterOperation{Payload: detach, Transaction: plangraph.TransactionAllowed}
			before[first] = append(before[first], &ast.AlterTableNode{Name: removal.Name, Operations: []ast.AlterOperation{operation}})
		}
	}
	if len(before) == 0 {
		return nodes
	}
	var result []ast.Node
	for at, node := range nodes {
		result = append(result, before[at]...)
		if !moved[at] {
			result = append(result, node)
		}
	}
	return result
}

func gainedPartitionMember(node ast.Node) *pgtable.PartitionMember {
	if table, ok := node.(*ast.CreateTableNode); ok {
		member, _, _ := pgtable.PartitionMemberOf(table.Facets)
		return member
	}
	if move := partitionMove(node); move != nil && move.Step == pgtable.PartitionAttach {
		return &move.Change.After.PartitionMember
	}
	return nil
}

func partitionMove(node ast.Node) *pgtable.MovePartition {
	alter, ok := node.(*ast.AlterTableNode)
	if !ok || len(alter.Operations) != 1 {
		return nil
	}
	operation, ok := alter.Operations[0].(*ast.ExtensionAlterOperation)
	if !ok {
		return nil
	}
	move, _ := operation.Payload.(*pgtable.MovePartition)
	return move
}

type detachDeadlines struct {
	gain, parentColumn, childDrop map[string]int
}

func (d detachDeadlines) detachAt(at int, parent, child string) int {
	if gain, ok := d.gain[parent]; ok {
		at = min(at, gain)
	}
	if change, ok := d.parentColumn[parent]; ok {
		at = min(at, change)
	}
	if drop, ok := d.childDrop[child]; ok {
		at = min(at, drop)
	}
	return at
}

func partitionDeadlines(nodes []ast.Node, semantics identifier.Semantics,
	key func(*pgtable.PartitionMember) string) detachDeadlines {
	d := detachDeadlines{gain: make(map[string]int), parentColumn: make(map[string]int), childDrop: make(map[string]int)}
	// Scan backward so each entry holds the earliest operation on that table.
	for at := len(nodes) - 1; at >= 0; at-- {
		node := nodes[at]
		if member := gainedPartitionMember(node); member != nil {
			d.gain[key(member)] = at
		}
		alter, ok := node.(*ast.AlterTableNode)
		if !ok {
			continue
		}
		name := semantics.QualifiedTableIdentityKey(alter.Name)
		for _, op := range alter.Operations {
			switch op.(type) {
			case *ast.DropConstraintOperation:
				// An inherited foreign key cannot drop until its table detaches.
				d.childDrop[name] = at
			case *ast.AddColumnOperation, *ast.ModifyColumnOperation, *ast.AlterColumnOperation,
				*ast.DropColumnOperation, *ast.RenameColumnOperation, *ast.AlterGeneratedColumnExpressionOperation:
				// PostgreSQL propagates a parent's change to every attached
				// child. The next parent expects the child's observed columns.
				d.parentColumn[name] = at
			}
		}
	}
	return d
}
