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

// tablePartTypes are the selector types that name a part of a table: what its
// definition holds and no table is dropped without. An extended property
// describes its table as a comment does. A trigger and a policy are not parts:
// each is an object of its own, which a statement of its own creates.
var tablePartTypes = []string{
	"column", "index", "constraint", "check", "foreign_key", "foreign-key", "fk", "extended_property",
}

// DroppedChildError reports exclude selectors that leave out a whole kind, such
// as `*[type=policy]`, where the run drops a relation that holds an object of
// it. The server removes a policy or a trigger with its table, so the drop
// would take what the selector was written to keep. A part of the table, such
// as an index, is no such object; see [TablePartExcludes].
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
	// Type is the selector type Selector names the object by.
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

// TablePartExcludes says which exclude selectors of scope leave out a whole
// kind that is part of a table, such as `*[type=index]`, as a sentence that
// names where the run read each. It is empty when none does.
//
// No run can keep a part of a table it drops, and every table has some, so a
// list that serves other commands as well does not stop a cleanup: the command
// warns with this sentence. A selector a project setting stands for is left out
// of it.
func TablePartExcludes(scope Scope) (string, error) {
	patterns, _, err := scope.writtenExcludes()
	if err != nil {
		return "", err
	}
	var selectors []string
	for _, pattern := range patterns {
		if pattern.leavesOutTableParts() {
			selectors = append(selectors, pattern.raw)
		}
	}
	groups := scope.ExcludeSources.groups(selectors)
	parts := make([]string, 0, len(groups))
	for _, group := range groups {
		parts = append(parts, fmt.Sprintf("%s leaves out parts of a table, and they go with each table the run drops: %s",
			group.selection, quoteSelectors(group.selectors)))
	}
	return strings.Join(parts, "; "), nil
}

// writtenExcludes parses the exclude selectors the operator wrote. One a
// project setting stands for says that the run does not manage the kind, so
// nothing is said about it.
func (s Scope) writtenExcludes() ([]resourcePattern, vocabulary, error) {
	if !s.Selections.Selected() {
		return nil, vocabulary{}, selectext.ErrUnselected
	}
	words := vocabulary{selections: s.Selections}
	patterns, err := parsePatterns(s.Exclude, resolvedDepthScope(s.patternScopeSchema()), words)
	if err != nil {
		return nil, vocabulary{}, err
	}
	foldPatterns(patterns, s.NameFolding)
	return slices.DeleteFunc(patterns, func(pattern resourcePattern) bool {
		return len(s.ExcludeSources.Written([]string{pattern.raw})) == 0
	}), words, nil
}

// leavesOutTableParts reports whether this exclusion names every object of a
// kind that is part of a table.
func (p resourcePattern) leavesOutTableParts() bool {
	return p.unquoted != "" && strings.Trim(p.unquoted, "*.") == "" && slices.ContainsFunc(tablePartTypes, func(selectorType string) bool {
		return p.matches(selectorType, "table.object", "schema.table.object")
	})
}

// RefuseDroppedChildren returns a [DroppedChildError] when an exclude selector
// of scope leaves out a whole kind and one of relations, which the run drops,
// holds an object of it that the server removes with the relation. A selector
// a project setting stands for says that the run does not manage the kind, and
// is not one of them.
//
// read returns the live state of the relations. It is called only when a
// selector leaves out a kind that a relation can hold, so another run reads
// nothing.
func RefuseDroppedChildren(scope Scope, relations []Resource, read func() (*catalog.Database, error)) error {
	patterns, words, err := scope.writtenExcludes()
	if err != nil {
		return err
	}
	patterns = slices.DeleteFunc(patterns, func(pattern resourcePattern) bool { return !pattern.leavesOutAChildKind(words) })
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
			return child.typeNamedBy(pattern, scope.DefaultSchema) != ""
		})
		if at < 0 {
			continue
		}
		child := children[at]
		refusal.Children = append(refusal.Children, DroppedChild{
			Selector: pattern.raw, Type: child.typeNamedBy(pattern, scope.DefaultSchema), Name: child.name,
			Relation: catalog.QualifyTableName(cmp.Or(child.schema, scope.DefaultSchema), child.relation),
		})
	}
	if len(refusal.Children) == 0 {
		return nil
	}
	return refusal
}

// leavesOutAChildKind reports whether this exclusion leaves out a whole kind
// whose objects a relation holds and is not made of, so that they go when the
// relation is dropped.
func (p resourcePattern) leavesOutAChildKind(words vocabulary) bool {
	if !p.leavesOutAWholeKind(words) {
		return false
	}
	types := []string{"trigger"}
	for _, selection := range words.childSelections() {
		types = append(types, selection.Types()...)
	}
	return slices.ContainsFunc(types, func(selectorType string) bool {
		return p.matches(selectorType, "table.object", "schema.table.object")
	})
}

// childSelections are the owners' selections whose objects of a table the
// server removes with it, though they are no part of it, such as a policy.
func (w vocabulary) childSelections() []selectext.Selection {
	return slices.DeleteFunc(slices.Clone(w.selections.Selections()), func(selection selectext.Selection) bool {
		return selection.OutlivesTable || slices.Contains(tablePartTypes, selection.Type)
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

// typeNamedBy is the first type of the child pattern names it by, or empty.
func (c relationChild) typeNamedBy(pattern resourcePattern, defaultSchema string) string {
	names := tableChildNameCandidates(cmp.Or(c.schema, defaultSchema), c.relation, c.name)
	at := slices.IndexFunc(c.types, func(selectorType string) bool { return pattern.matches(selectorType, names...) })
	if at < 0 {
		return ""
	}
	return c.types[at]
}

// relationChildren lists what the relations of live hold beside their own
// parts: triggers, and the owners' objects of a table, such as a policy.
func relationChildren(live *catalog.Database, words vocabulary) []relationChild {
	var children []relationChild
	for _, trigger := range live.Triggers {
		children = append(children, relationChild{types: []string{"trigger"}, schema: trigger.Schema, relation: trigger.Table, name: trigger.Name})
	}
	for _, policy := range live.RLSPolicies {
		schema, table := splitQualified(policy.Table)
		children = append(children, relationChild{types: []string{"policy"}, schema: schema, relation: table, name: policy.Name})
	}
	refs := live.FeatureObjects.Refs()
	for _, selection := range words.childSelections() {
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
