package triggerorder_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/triggerorder"
)

// ordered is three BEFORE INSERT triggers on t that run tr_b, tr_c, tr_a, a
// trigger of another event on t, and an unordered pair on u.
var ordered = []schemamodel.Trigger{
	{Name: "tr_a", Table: "t", Timing: "BEFORE", Event: "INSERT", Follows: "tr_c"},
	{Name: "tr_b", Table: "t", Timing: "BEFORE", Event: "INSERT"},
	{Name: "tr_c", Table: "t", Timing: "BEFORE", Event: "insert", Follows: "TR_B"},
	{Name: "tr_d", Table: "t", Timing: "BEFORE", Event: "UPDATE"},
	{Name: "tr_e", Table: "u", Timing: "BEFORE", Event: "INSERT"},
	{Name: "tr_f", Table: "u", Timing: "BEFORE", Event: "INSERT"},
}

// TestRecreated_HappyPath pins which triggers a plan creates again: the ones
// after the first changed trigger of an ordered group, in the order the
// triggers are in, and none of a group that states no order.
func TestRecreated_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		changed []int
		want    []int
	}{
		{name: "nothing changed", changed: nil, want: nil},
		{name: "the first trigger", changed: []int{1}, want: []int{0, 2}},
		{name: "the middle trigger", changed: []int{2}, want: []int{0}},
		{name: "the last trigger", changed: []int{0}, want: nil},
		{name: "a trigger of another event", changed: []int{3}, want: nil},
		{name: "an unordered group", changed: []int{4}, want: nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			changed := make(map[int]bool)
			for _, index := range test.changed {
				changed[index] = true
			}

			got := triggerorder.Recreated(ordered, strings.ToLower, func(index int) bool { return changed[index] })

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
