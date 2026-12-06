package triggerorder_test

import (
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/triggerorder"
)

// heldTriggers is what a target holds: BEFORE INSERT triggers on app.t that
// run tr_b, tr_x, tr_a, and a BEFORE UPDATE trigger tr_u on app.t.
var heldTriggers = []schemamodel.Trigger{
	{Name: "tr_a", Table: "app.t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_x"},
	{Name: "tr_b", Table: "app.t", Timing: "BEFORE", Event: "INSERT"},
	{Name: "tr_x", Table: "app.t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_b"},
	{Name: "tr_u", Table: "app.t", Timing: "BEFORE", Event: "UPDATE"},
}

// declared is a trigger the way a declaration that states no order writes
// it.
func declared(name, timing, event string) schemamodel.Trigger {
	return schemamodel.Trigger{Name: name, Table: "t", Timing: timing, Event: event}
}

// TestHeld_HappyPath pins the order a group that states none takes from the
// target: the held triggers in the order the target runs them, skipping one
// the declaration leaves out, then the triggers the target does not hold in
// the group, in the order they are declared.
func TestHeld_HappyPath(t *testing.T) {
	tests := []struct {
		name        string
		triggers    []schemamodel.Trigger
		matched     []int
		wantFollows []string
		wantGiven   []int
	}{
		{
			name:        "declared in another order",
			triggers:    []schemamodel.Trigger{declared("tr_a", "BEFORE", "INSERT"), declared("tr_b", "before", "insert")},
			matched:     []int{0, 1},
			wantFollows: []string{"tr_b", ""},
			wantGiven:   []int{0, 1},
		},
		{
			name: "triggers the target does not hold come last",
			triggers: []schemamodel.Trigger{
				declared("tr_new", "BEFORE", "INSERT"), declared("tr_a", "BEFORE", "INSERT"),
				declared("tr_next", "BEFORE", "INSERT"), declared("tr_b", "BEFORE", "INSERT"),
			},
			matched:     []int{-1, 0, -1, 1},
			wantFollows: []string{"tr_a", "tr_b", "tr_new", ""},
			wantGiven:   []int{0, 1, 2, 3},
		},
		{
			name:        "a held trigger now in another group counts as new to this one",
			triggers:    []schemamodel.Trigger{declared("tr_u", "BEFORE", "INSERT"), declared("tr_b", "BEFORE", "INSERT")},
			matched:     []int{3, 1},
			wantFollows: []string{"tr_b", ""},
			wantGiven:   []int{0, 1},
		},
		{
			name:        "a group with one trigger keeps none",
			triggers:    []schemamodel.Trigger{declared("tr_a", "BEFORE", "INSERT"), declared("tr_u", "BEFORE", "UPDATE")},
			matched:     []int{0, 3},
			wantFollows: []string{"", ""},
			wantGiven:   nil,
		},
		{
			name:        "a group the target holds none of keeps none",
			triggers:    []schemamodel.Trigger{declared("tr_p", "AFTER", "INSERT"), declared("tr_q", "AFTER", "INSERT")},
			matched:     []int{-1, -1},
			wantFollows: []string{"", ""},
			wantGiven:   nil,
		},
		{
			name: "a group that states an order keeps it",
			triggers: []schemamodel.Trigger{
				declared("tr_b", "BEFORE", "INSERT"),
				{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_new"},
				declared("tr_new", "BEFORE", "INSERT"),
			},
			matched:     []int{1, 0, -1},
			wantFollows: []string{"", "tr_new", ""},
			wantGiven:   nil,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			before := slices.Clone(test.triggers)

			got, given := triggerorder.Held(test.triggers, heldTriggers, test.matched, strings.ToLower)

			follows := make([]string, len(got))
			for index, trigger := range got {
				follows[index] = trigger.Follows
			}
			c.Assert(follows, qt.DeepEquals, test.wantFollows)
			c.Assert(given, qt.DeepEquals, test.wantGiven)
			c.Assert(test.triggers, qt.DeepEquals, before, qt.Commentf("triggers is not changed"))
		})
	}
}
