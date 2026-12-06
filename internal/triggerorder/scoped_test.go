package triggerorder_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/triggerorder"
)

// scopedLink reads a declared trigger for [triggerorder.Scoped].
func scopedLink(trigger schemamodel.Trigger) triggerorder.Link {
	return triggerorder.Link{Table: trigger.Table, Timing: trigger.Timing, Event: trigger.Event, Name: trigger.Name, Follows: trigger.Follows}
}

// withFollows is trigger following follows.
func withFollows(trigger schemamodel.Trigger, follows string) schemamodel.Trigger {
	trigger.Follows = follows
	return trigger
}

// TestScoped_FollowsTheNearestKeptTrigger resolves the Follows of the triggers
// a scope keeps out of tr_a, tr_x, tr_y, tr_b, which run in that order before
// an insert on t, and tr_z after it. A trigger that follows one the scope
// leaves out follows the nearest kept one before it, or none; a trigger of
// another group or one the scope keeps is not a predecessor of it, and a
// Follows that names no trigger is kept as written.
func TestScoped_FollowsTheNearestKeptTrigger(t *testing.T) {
	all := []schemamodel.Trigger{
		{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT"},
		{Name: "tr_x", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_a"},
		{Name: "tr_y", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "TR_X"},
		{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_y"},
		{Name: "tr_z", Table: "t", Timing: "AFTER", Event: "INSERT", Follows: "tr_unknown"},
	}
	tests := []struct {
		name string
		kept []int
		want []string
	}{
		{name: "every trigger", kept: []int{0, 1, 2, 3, 4}, want: []string{"", "tr_a", "TR_X", "tr_y", "tr_unknown"}},
		{name: "two left out", kept: []int{0, 3, 4}, want: []string{"", "tr_a", "tr_unknown"}},
		{name: "the first left out", kept: []int{1, 3}, want: []string{"", "TR_X"}},
		{name: "every predecessor left out", kept: []int{3}, want: []string{""}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			kept := make([]schemamodel.Trigger, 0, len(test.kept))
			for _, index := range test.kept {
				kept = append(kept, all[index])
			}

			scoped := triggerorder.Scoped(all, kept, strings.ToLower, scopedLink, withFollows)

			follows := make([]string, 0, len(scoped))
			for _, trigger := range scoped {
				follows = append(follows, trigger.Follows)
			}
			c.Assert(follows, qt.DeepEquals, test.want)
			c.Assert(kept[len(kept)-1].Follows, qt.Equals, all[test.kept[len(test.kept)-1]].Follows)
		})
	}
}

// TestSorted_PutsEachTriggerAfterTheOneItFollows sorts triggers read in name
// order, tr_a, tr_b, tr_c, that run tr_b, tr_c, tr_a, with an unordered
// group's trigger between them. A script that creates tr_a first is refused,
// since it names tr_c, which does not exist yet.
func TestSorted_PutsEachTriggerAfterTheOneItFollows(t *testing.T) {
	c := qt.New(t)
	triggers := []schemamodel.Trigger{
		{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_c"},
		{Name: "tr_u", Table: "u", Timing: "BEFORE", Event: "INSERT"},
		{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT"},
		{Name: "tr_c", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_b"},
	}

	sorted := triggerorder.Sorted(triggers, strings.ToLower)

	names := make([]string, 0, len(sorted))
	for _, trigger := range sorted {
		names = append(names, trigger.Name)
	}
	c.Assert(names, qt.DeepEquals, []string{"tr_b", "tr_u", "tr_c", "tr_a"})
	c.Assert(triggers[0].Name, qt.Equals, "tr_a")
}
