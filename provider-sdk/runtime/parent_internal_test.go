package runtime

// White-box testing required: the operating system assigns parent PIDs, so a process test cannot choose PID 1.

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestCheckedParentPID(t *testing.T) {
	tests := []struct {
		name, raw    string
		parent, want int
	}{
		{name: "container entry point", raw: "1", parent: 1, want: 1},
		{name: "ordinary host", raw: "42", parent: 42, want: 42},
		{name: "missing", parent: 1},
		{name: "malformed", raw: "1x", parent: 1},
		{name: "zero", raw: "0"},
		{name: "self", raw: "7", parent: 7},
		{name: "different parent", raw: "1", parent: 42},
		{name: "out of range", raw: "4294967296", parent: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			pid, err := checkedParentPID(tt.raw, 7, tt.parent)
			c.Assert(pid, qt.Equals, tt.want)
			c.Assert(err == nil, qt.Equals, tt.want != 0)
		})
	}
}
