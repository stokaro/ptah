package lintext_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
)

// A statement runs with another one where every branch it stands in holds the
// other too, no earlier than it.
func TestStatement_RunsWith(t *testing.T) {
	in := func(branches ...lintext.Branch) lintext.Statement { return lintext.Statement{Branches: branches} }
	for _, test := range []struct {
		name             string
		statement, other lintext.Statement
		want             bool
	}{
		{"both outside any branch", in(), in(), true},
		{"the other one in a branch", in(), in(lintext.Branch{ID: 1}), true},
		{"in one branch", in(lintext.Branch{ID: 1}), in(lintext.Branch{ID: 1}), true},
		{"the other one deeper", in(lintext.Branch{ID: 1}), in(lintext.Branch{ID: 1}, lintext.Branch{ID: 2}), true},
		{"the other one later in a block", in(lintext.Branch{ID: 1, Step: 1}), in(lintext.Branch{ID: 1, Step: 2}), true},

		{"the other one outside", in(lintext.Branch{ID: 1}), in(), false},
		{"in two branches", in(lintext.Branch{ID: 1}), in(lintext.Branch{ID: 2}), false},
		{"one level deeper", in(lintext.Branch{ID: 1}, lintext.Branch{ID: 2}), in(lintext.Branch{ID: 1}), false},
		{"the other one earlier in a block", in(lintext.Branch{ID: 1, Step: 2}), in(lintext.Branch{ID: 1, Step: 1}), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.statement.RunsWith(test.other), qt.Equals, test.want)
		})
	}
}
