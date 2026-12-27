package policyrender_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/renderer"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgpolicy"
	"ptah.run/feature/pgpolicy/policyrender"
)

// TestRegistry_ClosesAClauseAfterItsLineComment pins the closing parenthesis of
// a clause whose expression ends in a line comment, as the last line of a
// commented USING does in every source. Behind the comment on the same line the
// parenthesis is part of it, and the server reads to the end of the input. A
// comment that ends inside the expression needs nothing.
func TestRegistry_ClosesAClauseAfterItsLineComment(t *testing.T) {
	const own, short = "owner = current_user -- only own rows", "length(body) < 100 -- short"
	held := &pgpolicy.ObservedPolicy{Composition: pgpolicy.Permissive, Command: pgpolicy.CommandAll, Using: new("true"), WithCheck: new("true"),
		Roles: []pgpolicy.RoleSelector{{Keyword: pgpolicy.Public}}}
	for _, test := range []struct {
		name   string
		change pgpolicy.PolicyChange
		want   string
	}{
		{
			name:   "CREATE POLICY",
			change: pgpolicy.PolicyChange{After: &pgpolicy.DesiredPolicy{Using: new(own), WithCheck: new(short)}},
			want:   "CREATE POLICY \"p\" ON \"notes\"\n    USING (" + own + "\n)\n    WITH CHECK (" + short + "\n)\n;",
		},
		{
			name:   "ALTER POLICY",
			change: pgpolicy.PolicyChange{Before: held, After: &pgpolicy.DesiredPolicy{Using: new(own), WithCheck: new(short)}},
			want:   "ALTER POLICY \"p\" ON \"notes\" TO PUBLIC\n    USING (" + own + "\n)\n    WITH CHECK (" + short + "\n)\n;",
		},
		{
			name:   "a comment that ends inside the expression",
			change: pgpolicy.PolicyChange{After: &pgpolicy.DesiredPolicy{Using: new("-- own rows\nowner = '-- me' /* mine */")}},
			want:   "CREATE POLICY \"p\" ON \"notes\"\n    USING (-- own rows\nowner = '-- me' /* mine */)\n;",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.change.Access = schemaext.AccessEffect{Access: schemaext.AccessUnchanged, Reason: "not what this test reads"}

			statements, err := must.Must(policyrender.Registry()).Render(
				renderer.ExtensionContext{Target: "postgres", Capabilities: capability.Postgres17()},
				ast.StatementExtension, &pgpolicy.PolicyOperation{Table: "notes", Name: "p", Change: test.change})

			c.Assert(err, qt.IsNil)
			c.Assert(statements, qt.DeepEquals, []string{test.want})
		})
	}
}
