package providerhost

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
	"ptah.run/internal/planner/featurehost"
)

// Native access follows its object's lifecycle, so the common steps after it
// in the sequence do not wait for it: a provider may replace a table the plan
// removes later, create the object again, and only then grant on it. A
// native grant or revoke still waits for the nearest common step ahead of it
// that keeps its place, as every common step waits for the one before it, so
// the grants and revokes of a plan keep their source order where no object's
// lifecycle moves one later. Without that edge a grant on a topic the plan
// creates ran ahead of an earlier grant on a table, and ahead of the tables.
// Principal edits and repeated writes to the same access resource retain their
// source order; the native object's effects and owner supply its other edges.
func nativeAccessWindows(request featureplan.Request, nodes []ast.Node, metadata []featureplan.CommonStep, selections *scopeSelections) ([]int, []featurehost.CommonDependency, error) {
	if selections == nil {
		return nil, nil, nil
	}
	builder := objectidentity.NewBuilder(request.Identifiers)
	grants := grantObjects{selected: selections.selected}
	var movable []int
	access := make(map[int]objectidentity.Key)
	var principals []int
	isPrincipal := make([]bool, len(nodes))
	byResource := make(map[objectidentity.Key][]int)
	for index, node := range nodes {
		var objectType string
		switch typed := node.(type) {
		case *ast.GrantPrivilegeNode:
			objectType = typed.ObjectType
		case *ast.RevokePrivilegeNode:
			objectType = typed.ObjectType
		default:
			if _, _, principal := principalEffect(builder, node); principal {
				principals = append(principals, index)
				isPrincipal[index] = true
			}
			continue
		}
		if !grants.OwnsGrantType(objectType) {
			continue
		}
		expected, _, err := commonObjectMetadata(builder, nil, node, selections)
		if err != nil {
			return nil, nil, err
		}
		if index >= len(metadata) || !sameAccessEffects(metadata[index].Effects, expected.Effects) {
			return nil, nil, fmt.Errorf("%w: native access operand differs from its established footprint", schemaext.ErrInvalidValue)
		}
		movable = append(movable, index)
		access[index] = expected.Effects[1].Subject.Key()
		key := access[index]
		byResource[key] = append(byResource[key], index)
	}
	// Merge the two ordered lists for each grant. Earlier accesses to the
	// same resource already emitted their edges when we visited them.
	var dependencies []featurehost.CommonDependency
	for _, index := range movable {
		others := byResource[access[index]]
		others = others[1:]
		byResource[access[index]] = others
		for _, principal := range principals {
			for len(others) > 0 && others[0] < principal {
				dependencies = append(dependencies, featurehost.CommonDependency{Before: index, After: others[0]})
				others = others[1:]
			}
			dependencies = append(dependencies, featurehost.CommonDependency{Before: min(index, principal), After: max(index, principal)})
		}
		for _, other := range others {
			dependencies = append(dependencies, featurehost.CommonDependency{Before: index, After: other})
		}
	}
	// The nearest fixed step stays ahead of each access in a run. Edges
	// from principals are already present.
	previous := -1
	for _, index := range movable {
		if _, ok := access[index-1]; !ok {
			previous = index - 1
		}
		if previous >= 0 && !isPrincipal[previous] {
			dependencies = append(dependencies, featurehost.CommonDependency{Before: previous, After: index})
		}
	}
	return movable, dependencies, nil
}

// The second effect identifies the resource used to order access steps.
// Neither effect may differ from the footprint the host established.
func sameAccessEffects(got, want []plangraph.Effect) bool {
	return len(want) == 2 && slices.EqualFunc(got, want, func(a, b plangraph.Effect) bool {
		return a.Action == b.Action && a.Subject.Key() == b.Subject.Key()
	})
}
