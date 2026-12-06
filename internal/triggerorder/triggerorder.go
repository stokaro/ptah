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
// schema before the change, so both directions keep the order. A group whose
// declaration states no order takes the one the target runs it in first
// ([Held]), so a plan keeps that order too.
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

// Held returns triggers with an order for each group in which no trigger
// states one, taken from held, the triggers the target holds, and the indexes
// of the triggers it gave an order. matched[i] is the index in held of the
// trigger triggers[i] is, or -1 where the target holds none. key folds a
// trigger or table name the way the target compares it. triggers is not
// changed.
//
// A trigger created without FOLLOWS or PRECEDES runs after every trigger of
// its group, so a plan that creates one trigger of a group again moves it to
// the end: on MySQL 26.10 and MariaDB 12.3 a group created as tr_a, tr_b,
// tr_c ran tr_b, tr_c, tr_a after a plan changed tr_a's body. A declaration
// that states no order does not ask for that move. So the triggers the target
// holds in the group's table, timing and event keep the order the target runs
// them in, and the declared triggers the target does not hold there come after
// them, in the order they are declared. Each then follows the one before it,
// and [Recreated] creates again the triggers after one a plan creates. A group
// with one trigger, or none the target holds, has nothing to keep and is left
// as it is.
func Held(triggers, held []schemamodel.Trigger, matched []int, key func(string) string) ([]schemamodel.Trigger, []int) {
	rank := heldRanks(held, key)
	ordered := slices.Clone(triggers)
	var given []int
	for _, members := range allGroups(triggers, key) {
		if len(members) < 2 || statesOrder(triggers, members) {
			continue
		}
		// The pairing found each held trigger on the declared table, which
		// the two sides may spell differently, so the timing and the event
		// say whether it runs in this group.
		kept, added := splitBy(members, func(index int) bool {
			return matched[index] >= 0 && sameRun(held[matched[index]], triggers[index])
		})
		if len(kept) == 0 {
			continue
		}
		slices.SortStableFunc(kept, func(a, b int) int { return rank[matched[a]] - rank[matched[b]] })
		order := slices.Concat(kept, added)
		for at, index := range order {
			ordered[index].Follows = ""
			if at > 0 {
				ordered[index].Follows = triggers[order[at-1]].Name
			}
			given = append(given, index)
		}
	}
	slices.Sort(given)
	return ordered, given
}

// sameRun reports whether two triggers fire at the same timing and on the same
// event, whatever the spelling of their tables.
func sameRun(a, b schemamodel.Trigger) bool {
	return strings.EqualFold(strings.TrimSpace(a.Timing), strings.TrimSpace(b.Timing)) &&
		schemamodel.CanonicalTriggerEvent(a.Event) == schemamodel.CanonicalTriggerEvent(b.Event)
}

// splitBy returns the members keep reports true for and the rest, each in the
// order they are in.
func splitBy(members []int, keep func(int) bool) (kept, rest []int) {
	for _, index := range members {
		if keep(index) {
			kept = append(kept, index)
			continue
		}
		rest = append(rest, index)
	}
	return kept, rest
}

// heldRanks returns, for each trigger of held, its place in the order its
// group runs in, which each trigger's Follows states.
func heldRanks(held []schemamodel.Trigger, key func(string) string) []int {
	rank := make([]int, len(held))
	for _, members := range allGroups(held, key) {
		for at, index := range chain(held, members, key) {
			rank[index] = at
		}
	}
	return rank
}

// allGroups returns the indexes of the triggers of each group, in the order
// the groups first appear.
func allGroups(triggers []schemamodel.Trigger, key func(string) string) [][]int {
	positions := make(map[group]int)
	var members [][]int
	for index, trigger := range triggers {
		g := groupOf(trigger, key)
		position, ok := positions[g]
		if !ok {
			position = len(members)
			positions[g] = position
			members = append(members, nil)
		}
		members[position] = append(members[position], index)
	}
	return members
}

// groups returns the indexes of the triggers of each group that states an
// order, in the order the groups first appear.
func groups(triggers []schemamodel.Trigger, key func(string) string) [][]int {
	var result [][]int
	for _, members := range allGroups(triggers, key) {
		if statesOrder(triggers, members) {
			result = append(result, members)
		}
	}
	return result
}

// statesOrder reports whether a trigger among members states the trigger it
// follows.
func statesOrder(triggers []schemamodel.Trigger, members []int) bool {
	return slices.ContainsFunc(members, func(index int) bool {
		return strings.TrimSpace(triggers[index].Follows) != ""
	})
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

// Link is what [Scoped] reads of a trigger: the table, timing and event of the
// group it runs in, its name, and the trigger it follows.
type Link struct {
	Table, Timing, Event string
	Name, Follows        string
}

// Scoped returns kept, the triggers a scope keeps out of all, with each
// trigger's Follows resolved within the scope. A trigger that follows one the
// scope left out follows the nearest trigger before it in its group that the
// scope keeps, or none where there is none. key folds a trigger or table name
// the way the target compares it; link reads a trigger and withFollows returns
// a copy of it with another Follows. kept is not changed.
//
// A plan writes FOLLOWS with the trigger's Follows. One that names a trigger
// outside the compared scope is refused where the target does not hold it,
// with Error 3011 on MySQL 26.10 and Error 4031 on MariaDB 12.3, after the
// plan has dropped the trigger to create it again. A Follows that names no
// trigger of all is kept as written.
func Scoped[T any](all, kept []T, key func(string) string, link func(T) Link, withFollows func(T, string) T) []T {
	type member struct {
		group group
		name  string
	}
	memberOf := func(trigger T) (member, string) {
		l := link(trigger)
		g := groupOf(schemamodel.Trigger{Table: l.Table, Timing: l.Timing, Event: l.Event}, key)
		return member{group: g, name: key(strings.TrimSpace(l.Name))}, strings.TrimSpace(l.Follows)
	}
	inScope := make(map[member]bool, len(kept))
	for _, trigger := range kept {
		m, _ := memberOf(trigger)
		inScope[m] = true
	}
	leftOut := make(map[member]string)
	for _, trigger := range all {
		if m, follows := memberOf(trigger); !inScope[m] {
			leftOut[m] = follows
		}
	}
	if len(leftOut) == 0 {
		return kept
	}
	scoped := slices.Clone(kept)
	for index, trigger := range scoped {
		m, follows := memberOf(trigger)
		resolved, seen := follows, make(map[member]bool)
		for resolved != "" {
			before := member{group: m.group, name: key(resolved)}
			next, left := leftOut[before]
			if inScope[before] || !left {
				break
			}
			if seen[before] {
				resolved = ""
				break
			}
			seen[before] = true
			resolved = next
		}
		if resolved != follows {
			scoped[index] = withFollows(trigger, resolved)
		}
	}
	return scoped
}

// Placed returns triggers with trigger added where a CREATE TRIGGER statement
// places it on an engine that orders triggers: after the trigger named other
// where clause is FOLLOWS, before it where clause is PRECEDES, and after every
// trigger of its group where clause is empty. key folds a trigger or table
// name the way the target compares it. triggers is not changed.
//
// Placed by a clause, every trigger of the group follows the one before it in
// the order the statements build, so a PRECEDES, or a FOLLOWS naming a
// trigger another one already follows, states the order the server runs. A
// group no clause has placed keeps no Follows, as a group with no stated
// order. A clause naming no trigger of the group places the trigger last and
// keeps FOLLOWS as written.
func Placed(triggers []schemamodel.Trigger, trigger schemamodel.Trigger, clause, other string, key func(string) string) []schemamodel.Trigger {
	placed := append(slices.Clone(triggers), trigger)
	added := len(triggers)
	g := groupOf(trigger, key)
	var members []int
	stated := false
	for index, existing := range triggers {
		if groupOf(existing, key) == g {
			members = append(members, index)
			stated = stated || strings.TrimSpace(existing.Follows) != ""
		}
	}
	order := chain(triggers, members, key)
	position := slices.IndexFunc(order, func(index int) bool { return key(triggers[index].Name) == key(strings.TrimSpace(other)) })
	switch {
	case strings.EqualFold(clause, "FOLLOWS") && position >= 0:
		position++
	case strings.EqualFold(clause, "PRECEDES") && position >= 0:
	case strings.EqualFold(clause, "FOLLOWS"):
		placed[added].Follows = strings.TrimSpace(other)
		return placed
	case !stated:
		return placed
	default:
		position = len(order)
	}
	order = slices.Insert(order, position, added)
	for at, index := range order {
		placed[index].Follows = ""
		if at > 0 {
			placed[index].Follows = placed[order[at-1]].Name
		}
	}
	return placed
}

// Sorted returns triggers with the triggers of each group that states an
// order moved, within the places the group holds, into that order, so each
// trigger comes after the one it follows. A script that creates them in this
// order runs on the server: FOLLOWS naming a trigger created later is refused
// with Error 3011 on MySQL 26.10. Triggers of a group that states no order
// keep their places. triggers is not changed.
func Sorted(triggers []schemamodel.Trigger, key func(string) string) []schemamodel.Trigger {
	sorted := slices.Clone(triggers)
	for _, members := range groups(triggers, key) {
		for at, index := range chain(triggers, members, key) {
			sorted[members[at]] = triggers[index]
		}
	}
	return sorted
}
