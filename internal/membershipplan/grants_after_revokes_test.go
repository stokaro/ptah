package membershipplan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/membershipplan"
)

// TestGrantsAfterRevokes marks a grant that closes a loop of memberships, the
// one a server refuses, and leaves every other grant to run before the
// revokes. A Key names the role and the member: {Role: "b", Member: "a"} is a
// in b.
func TestGrantsAfterRevokes(t *testing.T) {
	tests := []struct {
		name   string
		held   []membershipplan.Key
		grants []membershipplan.Key
		want   []bool
	}{
		{
			name:   "a grant beside unrelated memberships runs first",
			held:   []membershipplan.Key{{Role: "readers", Member: "app"}},
			grants: []membershipplan.Key{{Role: "writers", Member: "app"}},
			want:   []bool{false},
		},
		{
			name:   "a grant that reverses a held membership waits",
			held:   []membershipplan.Key{{Role: "b", Member: "a"}},
			grants: []membershipplan.Key{{Role: "a", Member: "b"}},
			want:   []bool{true},
		},
		{
			name:   "a grant that closes a longer loop waits",
			held:   []membershipplan.Key{{Role: "b", Member: "a"}, {Role: "c", Member: "b"}},
			grants: []membershipplan.Key{{Role: "a", Member: "c"}},
			want:   []bool{true},
		},
		{
			name:   "a grant of a role to itself waits",
			grants: []membershipplan.Key{{Role: "a", Member: "a"}},
			want:   []bool{true},
		},
		{
			name:   "a loop the grants close among themselves waits at its last grant",
			grants: []membershipplan.Key{{Role: "b", Member: "a"}, {Role: "c", Member: "b"}, {Role: "a", Member: "c"}},
			want:   []bool{false, false, true},
		},
		{
			name:   "a grant that waits is not held for the grants after it",
			held:   []membershipplan.Key{{Role: "b", Member: "a"}, {Role: "b", Member: "e"}},
			grants: []membershipplan.Key{{Role: "a", Member: "b"}, {Role: "e", Member: "a"}},
			want:   []bool{true, false},
		},
		{
			name:   "a membership in the same direction as a held chain runs first",
			held:   []membershipplan.Key{{Role: "b", Member: "a"}, {Role: "c", Member: "b"}},
			grants: []membershipplan.Key{{Role: "c", Member: "a"}},
			want:   []bool{false},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(membershipplan.GrantsAfterRevokes(test.held, test.grants), qt.DeepEquals, test.want)
		})
	}
}
