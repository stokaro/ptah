package pgpolicy_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/feature/pgpolicy"
)

// A policy holds the expressions of the clauses it has, USING first, so a
// host keeping its table finds the routines either calls.
func TestObservedPolicy_Expressions(t *testing.T) {
	tests := []struct {
		name   string
		policy *pgpolicy.ObservedPolicy
		want   []string
	}{
		{
			name:   "both clauses",
			policy: &pgpolicy.ObservedPolicy{Using: new("app.visible(owner)"), WithCheck: new("app.writable(owner)")},
			want:   []string{"app.visible(owner)", "app.writable(owner)"},
		},
		{name: "WITH CHECK alone", policy: &pgpolicy.ObservedPolicy{WithCheck: new("app.writable(owner)")}, want: []string{"app.writable(owner)"}},
		{name: "no clause", policy: &pgpolicy.ObservedPolicy{}},
		{name: "nil policy"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var holder schemaext.ExpressionHolder = test.policy

			got := holder.Expressions()

			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}
