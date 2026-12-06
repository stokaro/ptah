// Package triggerorder holds the rule that keeps the order triggers of one
// table, timing and event run in when a plan creates some of them again, on an
// engine that orders them, as MySQL and MariaDB do.
//
// Such an engine runs a trigger created without FOLLOWS or PRECEDES after
// every other trigger of its group. A plan that creates one trigger again, for
// a body change or because it moved, writes FOLLOWS with the trigger it runs
// after, which puts it in place. The trigger that runs first has none to
// follow, and a trigger created again lands after the ones that already
// exist, so every trigger after the first one a plan creates is created again
// too, each after the one before it. The comparison applies the rule to the
// desired schema, and the rollback a migration writes applies it to the
// schema before the change, so both directions keep the order.
package triggerorder

import (
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
)

// group is the table, timing and event triggers share an order in.
type group struct{ table, timing, event string }

// Recreated returns the indexes of the triggers in triggers that a plan has to
// create again because a trigger before them in their group's order is
// created, or created again. changed reports whether the plan creates the
// trigger at an index. key folds a trigger or table name the way the target
// compares it.
//
// The order is the one each trigger's Follows states. A group in which no
// trigger states one has no declared order, and nothing in it is created
// again for the order's sake. The indexes come in the order the triggers are
// in, and no changed index is among them.
func Recreated(triggers []schemamodel.Trigger, key func(string) string, changed func(int) bool) []int {
	var recreated []int
	for _, members := range groups(triggers, key) {
		started := false
		for _, index := range chain(triggers, members, key) {
			switch {
			case changed(index):
				started = true
			case started:
				recreated = append(recreated, index)
			}
		}
	}
	slices.Sort(recreated)
	return recreated
}

// groups returns the indexes of the triggers of each group that states an
// order, in the order the groups first appear.
func groups(triggers []schemamodel.Trigger, key func(string) string) [][]int {
	positions := make(map[group]int)
	var members [][]int
	stated := make(map[group]bool)
	for index, trigger := range triggers {
		g := groupOf(trigger, key)
		position, ok := positions[g]
		if !ok {
			position = len(members)
			positions[g] = position
			members = append(members, nil)
		}
		members[position] = append(members[position], index)
		if strings.TrimSpace(trigger.Follows) != "" {
			stated[g] = true
		}
	}
	result := make([][]int, 0, len(members))
	for _, indexes := range members {
		if stated[groupOf(triggers[indexes[0]], key)] {
			result = append(result, indexes)
		}
	}
	return result
}

// chain returns members in the order their Follows states: a trigger that
// follows none of the others first, then each trigger after the one it
// follows. A trigger the walk does not reach, such as one that follows a
// trigger outside the group, comes after the chain in the order it is in.
func chain(triggers []schemamodel.Trigger, members []int, key func(string) string) []int {
	next := make(map[string][]int, len(members))
	names := make(map[string]bool, len(members))
	for _, index := range members {
		names[key(triggers[index].Name)] = true
	}
	var roots []int
	for _, index := range members {
		follows := strings.TrimSpace(triggers[index].Follows)
		if follows == "" || !names[key(follows)] {
			roots = append(roots, index)
			continue
		}
		next[key(follows)] = append(next[key(follows)], index)
	}
	ordered := make([]int, 0, len(members))
	seen := make(map[int]bool, len(members))
	var walk func(int)
	walk = func(index int) {
		if seen[index] {
			return
		}
		seen[index] = true
		ordered = append(ordered, index)
		for _, after := range next[key(triggers[index].Name)] {
			walk(after)
		}
	}
	for _, root := range roots {
		walk(root)
	}
	for _, index := range members {
		walk(index)
	}
	return ordered
}

// groupOf is the group trigger runs in.
func groupOf(trigger schemamodel.Trigger, key func(string) string) group {
	return group{
		table:  key(trigger.Table),
		timing: strings.ToUpper(strings.TrimSpace(trigger.Timing)),
		event:  schemamodel.CanonicalTriggerEvent(trigger.Event),
	}
}
