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
	firstGain, firstDrop := partitionDeadlines(nodes, semantics, key)
	if len(firstGain) == 0 && len(firstDrop) == 0 {
		return nodes
	}
	moved := make(map[int]bool)
	before := make(map[int][]ast.Node)
	for at, node := range nodes {
		if move := partitionMove(node); move != nil && move.Step == pgtable.PartitionDetach {
			first := at
			if gain, present := firstGain[key((*pgtable.PartitionMember)(move.Change.Before))]; present {
				first = min(first, gain)
			}
			table := node.(*ast.AlterTableNode)
			if drop, present := firstDrop[semantics.QualifiedTableIdentityKey(table.Name)]; present {
				first = min(first, drop)
			}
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
		if first, gains := firstGain[key(member)]; gains {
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

func constraintDropTable(node ast.Node) (string, bool) {
	alter, ok := node.(*ast.AlterTableNode)
	if !ok {
		return "", false
	}
	for _, op := range alter.Operations {
		if _, drop := op.(*ast.DropConstraintOperation); drop {
			return alter.Name, true
		}
	}
	return "", false
}

func partitionDeadlines(nodes []ast.Node, semantics identifier.Semantics,
	key func(*pgtable.PartitionMember) string) (map[string]int, map[string]int) {
	firstGain := make(map[string]int)
	firstDrop := make(map[string]int)
	for at, node := range nodes {
		// A foreign key normally drops early to release its referenced
		// key. An inherited copy cannot drop until its table detaches.
		if table, drops := constraintDropTable(node); drops {
			name := semantics.QualifiedTableIdentityKey(table)
			if _, present := firstDrop[name]; !present {
				firstDrop[name] = at
			}
		}
		if member := gainedPartitionMember(node); member != nil {
			parent := key(member)
			if _, present := firstGain[parent]; !present {
				firstGain[parent] = at
			}
		}
	}
	return firstGain, firstDrop
}
