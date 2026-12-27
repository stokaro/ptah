package difftypes_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/difftypes"
)

// TestEnumDiff_Reverse_Order pins which rollback brings the held order back. A
// type that loses a value takes the declared order with it, so its rollback
// creates it with the held one. An order the change leaves has none to restore.
func TestEnumDiff_Reverse_Order(t *testing.T) {
	tests := []struct {
		name string
		enum difftypes.EnumDiff
		want bool
	}{
		{name: "a value removed", enum: difftypes.EnumDiff{Reordered: true, ValuesRemoved: []string{"old"}}, want: true},
		{name: "a value removed in the same order", enum: difftypes.EnumDiff{ValuesRemoved: []string{"old"}}},
		{name: "a value added", enum: difftypes.EnumDiff{Reordered: true, ValuesAdded: []string{"new"}}, want: true},
		{name: "the order somebody asked for", enum: difftypes.EnumDiff{Reordered: true, RebuildForOrder: true}, want: true},
		{name: "the order alone", enum: difftypes.EnumDiff{Reordered: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.enum.HeldValues, test.enum.DeclaredValues = []string{"b", "a"}, []string{"a", "b"}

			got := test.enum.Reverse()

			c.Assert(got.Rebuilds(), qt.Equals, test.want)
			c.Assert(got.DeclaredValues, qt.DeepEquals, []string{"b", "a"})
		})
	}
}
