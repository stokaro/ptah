package atlasfilter

import (
	"strings"

	"ptah.run/core/selectext"
	"ptah.run/internal/readscope"
)

// selectorKind is an object kind a reader needs a privilege to see, with the
// selector type that leaves it out and whether a selector has to reach it
// through its table.
type selectorKind struct {
	selectorType string
	kinds        []readscope.Kind
	child        bool
}

// Each object kind a reader needs a privilege to see, with the selector type
// that leaves it out and the part of a name a selector has to reach.
var (
	// A table leaves with its constraints and triggers, as [exclusionState.filterConstraints]
	// and [exclusionState.filterTriggers] drop them with it.
	tableKinds = []readscope.Kind{readscope.Tables, readscope.Constraints, readscope.Triggers}

	selectorKinds = []selectorKind{
		{selectorType: "table", kinds: tableKinds},
		{selectorType: "view", kinds: []readscope.Kind{readscope.Views}},
		{selectorType: "function", kinds: []readscope.Kind{readscope.Routines}},
		{selectorType: "trigger", kinds: []readscope.Kind{readscope.Triggers}, child: true},
		{selectorType: "constraint", kinds: []readscope.Kind{readscope.Constraints}, child: true},
		{selectorType: "event", kinds: []readscope.Kind{readscope.Events}},
	}
)

// KindsLeftOut names the object kinds a run's selectors leave out whole, so a
// schema read does not have to answer for them.
//
// Only a selector that names a whole kind counts: `*[type=trigger]` does, and
// `audit_*[type=trigger]` does not, because a read that cannot see a trigger
// cannot say what it is called. An exclusion that names every object of an
// owner's model leaves out [readscope.Owned] of that model too, as
// [resourcePattern.wholeOwnerKinds] decides. A foreign key or check selector does not leave
// constraints out either: the catalog row that hides a foreign key or a CHECK
// constraint hides a primary key with it, so `*[type=check]` still needs the
// read. A malformed selector counts for nothing here; the filter refuses it.
//
// `diff.skip` is not a selector and has no say. It leaves destructive changes out
// of a plan, and the comparison still reads the kind to find what to add.
func KindsLeftOut(selections selectext.Set, exclude, include []string) []readscope.Kind {
	if !selections.Selected() {
		return nil
	}
	words := vocabulary{selections: selections}
	var left []readscope.Kind
	for _, value := range exclude {
		for part := range strings.SplitSeq(value, ",") {
			pattern, err := parsePattern(part, filterKindExclude, words)
			if err == nil {
				left = append(left, pattern.wholeKinds()...)
				left = append(left, pattern.wholeOwnerKinds(words)...)
			}
		}
	}
	selectors, err := parseIncludeSelectors(include, words)
	if err == nil && len(selectors) > 0 {
		left = append(left, kindsNotIncluded(selectors)...)
	}
	return left
}

// wholeKinds names the kinds this exclusion removes every object of. An
// exclusion of every schema removes every object of each of them, because each
// of them is in a schema.
func (p resourcePattern) wholeKinds() []readscope.Kind {
	if p.unquoted == "" || len(p.fields) > 0 || strings.Trim(p.unquoted, "*.") != "" {
		return nil
	}
	everySchema := p.leavesEverySchemaOut()
	var kinds []readscope.Kind
	for _, candidate := range selectorKinds {
		if everySchema {
			kinds = append(kinds, candidate.kinds...)
			continue
		}
		// The two spellings a filter offers an object of this kind: bare and
		// qualified by its schema.
		names := []string{"object", "schema.object"}
		if candidate.child {
			names = []string{"table.object", "schema.table.object"}
		}
		if p.matches(candidate.selectorType, names...) {
			kinds = append(kinds, candidate.kinds...)
		}
	}
	return kinds
}

// leavesOutAWholeKind reports whether this exclusion removes every object of a
// kind, a common one or an owner's model. It says something about the run
// whether or not the database holds an object of the kind: a read can leave the
// kind out, and a project's list reaches targets that have none. So it counts
// as matched wherever a selector that names nothing is refused. A run that
// drops relations keeps nothing by it, and asks [RefuseDroppedChildren] as well.
func (p resourcePattern) leavesOutAWholeKind(words vocabulary) bool {
	return len(p.wholeKinds()) != 0 || len(p.wholeOwnerKinds(words)) != 0
}

// wholeOwnerKinds names the owners' models this exclusion removes every object
// of, as [readscope.Owned] kinds: a selection whose type the pattern names, by
// a glob of stars alone that reaches both a schema-qualified object and a
// schema-qualified object of a table. `*[type=policy]` and `*.*[type=policy]`
// reach both; `*.*.*[type=policy]` reaches no object that is not a table's,
// and a read that skipped the model on its word would describe one wrong, so
// it counts for nothing here and the read stays.
//
// An include leaves no owner's model out: the read is the safe side, and the
// projection after it decides what an include keeps.
func (p resourcePattern) wholeOwnerKinds(words vocabulary) []readscope.Kind {
	var kinds []readscope.Kind
	for _, selection := range words.selections.Selections() {
		if p.namesEveryOwned(selection) {
			kinds = append(kinds, readscope.Owned(selection.Kind))
		}
	}
	return kinds
}

// namesEveryOwned reports whether this exclusion names every object of
// selection's model. [KindsLeftOut] reads it to keep the read away from the
// model, and [newExclusionState] to count the selector as having named the
// objects such a read did not list, both through
// [resourcePattern.wholeOwnerKinds]. Two predicates would agree until one of
// them learned a new glob, and then a read would skip a model the filter
// reports as unmatched, or the other way round.
func (p resourcePattern) namesEveryOwned(selection selectext.Selection) bool {
	if selection.Naming == selectext.SchemaWide || p.unquoted == "" || len(p.fields) > 0 || strings.Trim(p.unquoted, "*.") != "" {
		return false
	}
	for _, selectorType := range selection.Types() {
		if p.matches(selectorType, "schema.object") && p.matches(selectorType, "schema.table.object") {
			return true
		}
	}
	return false
}

// kindsNotIncluded names the kinds no include selector can select. A selector
// with no type can name an object of any kind. Children ride along with their
// table, so only top-level types appear here.
func kindsNotIncluded(selectors []resourcePattern) []readscope.Kind {
	var left []readscope.Kind
	for _, candidate := range selectorKinds {
		if candidate.child {
			continue
		}
		selected := false
		for _, selector := range selectors {
			_, typed := selector.types[candidate.selectorType]
			selected = selected || typed || len(selector.types) == 0
		}
		if !selected {
			left = append(left, candidate.kinds...)
		}
	}
	return left
}
