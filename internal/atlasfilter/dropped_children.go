package atlasfilter

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/selectext"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/mysqlname"
)

// DroppedChildError reports exclude selectors that leave out a whole kind, such
// as `*[type=policy]`, where the run drops a relation that holds an object of
// it. The server removes a policy, a trigger, an index or a constraint with its
// table, so the drop would take what the selector was written to keep.
type DroppedChildError struct {
	// Children holds the first such object of each selector, in the order the
	// scope lists the selectors.
	Children []DroppedChild
	// Sources names where the run read each selector; see
	// [UnmatchedExcludeError.Sources].
	Sources ExcludeSources
}

// DroppedChild is an object that goes with a dropped relation although Selector
// leaves it out.
type DroppedChild struct {
	Selector string
	// Type is the selector type that names the object.
	Type string
	Name string
	// Relation is the relation that holds the object, qualified by its schema.
	Relation string
}

func (e *DroppedChildError) Error() string {
	parts := make([]string, 0, len(e.Children))
	for _, child := range e.Children {
		parts = append(parts, fmt.Sprintf("%s leaves out %q, and %s %q would go with %q, which the run drops",
			e.Sources.selection(child.Selector), child.Selector, child.Type, child.Name, child.Relation))
	}
	return strings.Join(parts, "; ")
}

// RefuseDroppedChildren returns a [DroppedChildError] when an exclude selector
// of scope leaves out a whole kind and one of relations, which the run drops,
// holds an object of it. A selector a project setting stands for says that the
// run does not manage the kind, and is not one of them.
//
// read returns the live state of the relations. It is called only when a
// selector leaves out a kind that a relation can hold, so another run reads
// nothing.
func RefuseDroppedChildren(scope Scope, relations []Resource, read func() (*catalog.Database, error)) error {
	if !scope.Selections.Selected() {
		return selectext.ErrUnselected
	}
	words := vocabulary{selections: scope.Selections}
	patterns, err := parsePatterns(scope.Exclude, resolvedDepthScope(scope.patternScopeSchema()), words)
	if err != nil {
		return err
	}
	foldPatterns(patterns, scope.NameFolding)
	patterns = slices.DeleteFunc(patterns, func(pattern resourcePattern) bool {
		return len(scope.ExcludeSources.Written([]string{pattern.raw})) == 0 || !pattern.leavesOutAChildKind(words)
	})
	if len(patterns) == 0 || len(relations) == 0 {
		return nil
	}
	live, err := read()
	if err != nil {
		return err
	}
	children := slices.DeleteFunc(relationChildren(live, words), func(child relationChild) bool {
		return !slices.ContainsFunc(relations, func(relation Resource) bool { return child.heldBy(relation, scope.NameFolding) })
	})
	refusal := &DroppedChildError{Sources: scope.ExcludeSources}
	for _, pattern := range patterns {
		at := slices.IndexFunc(children, func(child relationChild) bool {
			return child.namedBy(pattern, scope.DefaultSchema)
		})
		if at < 0 {
			continue
		}
		child := children[at]
		refusal.Children = append(refusal.Children, DroppedChild{
			Selector: pattern.raw, Type: child.types[0], Name: child.name,
			Relation: catalog.QualifyTableName(cmp.Or(child.schema, scope.DefaultSchema), child.relation),
		})
	}
	if len(refusal.Children) == 0 {
		return nil
	}
	return refusal
}

// leavesOutAChildKind reports whether this exclusion leaves out a whole kind
// whose objects a relation holds, so that they go when the relation is dropped.
func (p resourcePattern) leavesOutAChildKind(words vocabulary) bool {
	if !p.leavesOutAWholeKind(words) {
		return false
	}
	types := []string{"trigger", "index", "constraint"}
	for _, selection := range words.selections.Selections() {
		types = append(types, selection.Types()...)
	}
	return slices.ContainsFunc(types, func(selectorType string) bool {
		return p.matches(selectorType, "table.object", "schema.table.object")
	})
}

// relationChild is an object a relation holds, under every selector type that
// names it.
type relationChild struct {
	types                  []string
	schema, relation, name string
}

// heldBy reports whether relation holds the child, on a server that reads names
// as folding says. Where either side names no schema, the relation's name
// decides, so an object the run could lose is not missed.
func (c relationChild) heldBy(relation Resource, folding catalog.NameFolding) bool {
	same := func(one, other string) bool {
		return one == other || folding == catalog.NameFoldingFolds && mysqlname.Lowered(one) == mysqlname.Lowered(other)
	}
	return same(c.relation, relation.Name) &&
		(c.schema == "" || relation.Schema == "" || same(c.schema, relation.Schema))
}

func (c relationChild) namedBy(pattern resourcePattern, defaultSchema string) bool {
	names := tableChildNameCandidates(cmp.Or(c.schema, defaultSchema), c.relation, c.name)
	return slices.ContainsFunc(c.types, func(selectorType string) bool { return pattern.matches(selectorType, names...) })
}

// relationChildren lists what the relations of live hold: triggers,
// constraints, indexes, and the owners' objects of a table, such as a policy.
func relationChildren(live *catalog.Database, words vocabulary) []relationChild {
	var children []relationChild
	for _, trigger := range live.Triggers {
		children = append(children, relationChild{types: []string{"trigger"}, schema: trigger.Schema, relation: trigger.Table, name: trigger.Name})
	}
	for _, constraint := range live.Constraints {
		children = append(children, relationChild{
			types: constraintTypes(constraint.Type), schema: constraint.Schema, relation: constraint.TableName, name: constraint.Name,
		})
	}
	for _, index := range live.Indexes {
		children = append(children, relationChild{types: []string{"index"}, schema: index.Schema, relation: index.TableName, name: index.Name})
	}
	for _, policy := range live.RLSPolicies {
		schema, table := splitQualified(policy.Table)
		children = append(children, relationChild{types: []string{"policy"}, schema: schema, relation: table, name: policy.Name})
	}
	refs := live.FeatureObjects.Refs()
	for _, selection := range words.selections.Selections() {
		for _, ref := range refs {
			if ref.Kind == objectidentity.Kind(selection.Kind) && featureselect.OfTable(ref) {
				children = append(children, relationChild{
					types: selection.Types(), schema: ref.Schema.Authored(), relation: ref.Parent.Source, name: ref.Name.Source,
				})
			}
		}
	}
	return children
}
