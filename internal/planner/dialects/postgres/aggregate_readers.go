package postgres

import (
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgaggregate"
	"ptah.run/internal/tableref"
)

// readersAheadOfRecreatedAggregates puts the drop of each view, materialized
// view and function that leaves in the plan, and that calls an aggregate the
// plan drops and creates again, ahead of that aggregate, with the drops of what
// reads them. The aggregate is created again where a new view may call it, which
// is ahead of the removals, and PostgreSQL drops no aggregate a view or a function
// calls: DROP AGGREGATE answers `cannot drop function ... because other objects
// depend on it` (SQLSTATE 2BP01), measured on 18.7.
func (p *Planner) readersAheadOfRecreatedAggregates(nodes []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []ast.Node {
	first, aggregates := recreatedAggregates(nodes)
	if len(aggregates) == 0 {
		return nodes
	}
	readers := p.leavingReadersOf(diff, aggregates, semantics)
	var ahead, rest []ast.Node
	for _, node := range nodes[first:] {
		if slices.ContainsFunc(leavingObjectNames(node), func(name string) bool { return readers[semantics.QualifiedTableIdentityKey(name)] }) {
			ahead = append(ahead, node)
			continue
		}
		rest = append(rest, node)
	}
	return slices.Concat(nodes[:first], ahead, rest)
}

// recreatedAggregates answers the position of the first aggregate nodes drop and
// create again, and the name of each.
func recreatedAggregates(nodes []ast.Node) (first int, names []string) {
	for at, node := range nodes {
		statement, ok := node.(*ast.ExtensionStatement)
		if !ok {
			continue
		}
		operation, ok := statement.Payload.(*pgaggregate.Operation)
		if !ok || operation.Action != pgaggregate.Recreate {
			continue
		}
		if len(names) == 0 {
			first = at
		}
		names = append(names, tableref.CanonicalExact(operation.Schema, operation.Name))
	}
	return first, names
}

// leavingReadersOf keys the views, the materialized views and the routines the
// diff removes that read one of names, directly or through one another.
func (p *Planner) leavingReadersOf(diff *difftypes.SchemaDiff, names []string, semantics identifier.Semantics) map[string]bool {
	views := removedViewLikes(diff)
	routines := slices.Concat(diff.FunctionsRemoved, diff.ProceduresRemoved)
	readers := make(map[string]bool)
	for len(names) > 0 {
		var found []string
		for _, view := range readersOf(views, names, semantics) {
			found = append(found, view.Name)
		}
		for _, routine := range routines {
			if slices.ContainsFunc(names, func(name string) bool {
				return p.routineHolds(routine, difftypes.RoutineChange{Function: schemamodel.Function{Name: name}}, diff)
			}) {
				found = append(found, routine.Name)
			}
		}
		names = slices.DeleteFunc(found, func(name string) bool {
			key := semantics.QualifiedTableIdentityKey(name)
			seen := readers[key]
			readers[key] = true
			return seen
		})
	}
	return readers
}

// leavingObjectNames is the views and the routines a statement drops, or the
// object it takes a privilege on, which a plan does before it drops the object.
func leavingObjectNames(node ast.Node) []string {
	switch node := node.(type) {
	case *ast.RevokePrivilegeNode:
		return []string{node.ObjectName}
	case *ast.DropViewNode:
		return []string{node.Name}
	case *ast.DropMaterializedViewNode:
		return []string{node.Name}
	case *ast.DropFunctionNode:
		var names []string
		for _, target := range node.Targets() {
			names = append(names, target.Name)
		}
		return names
	default:
		return nil
	}
}
