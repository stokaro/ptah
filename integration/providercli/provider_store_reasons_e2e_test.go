//go:build integration

package providercli_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/provider-sdk/provider"
)

// The error-reasons fixture refuses to prepare the stores that
// PTAH_FIXTURE_REFUSED_STORES names, with a result that confirms the refusal and
// gives the fixture's own reason. The refused revision table carries a fake
// credential beside the reason, in its message and its diagnostic code, which no
// host prints.

// refusedStores selects the fixture that refuses stores, with more environment.
func refusedStores(c *qt.C, stores string, environment ...string) providerCLI {
	c.Helper()
	return newProviderCLI(c, fixtureSpec(c, "error-reasons", append([]string{"PTAH_FIXTURE_REFUSED_STORES=" + stores}, environment...)...))
}

// TestProviderRefusedRevisionTable_FailurePath runs a migration on a database
// whose revision table the provider refuses. The outcome is a confirmed refusal,
// with the reason after it where the provider lists errors.reasons and without
// one where it does not. Nothing is applied.
func TestProviderRefusedRevisionTable_FailurePath(t *testing.T) {
	for _, test := range []struct {
		name        string
		environment []string
		want        string
	}{
		{name: "a provider that lists the feature",
			want: `(?s).*failed to initialize migrations table: provider history outcome is REFUSED: the revision table has another layout\n`},
		{name: "a provider that does not list it", environment: []string{"PTAH_FIXTURE_OMITTED=" + provider.ErrorReasonsFeature},
			want: `(?s).*failed to initialize migrations table: provider history outcome is REFUSED\n`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := refusedStores(c, "history", test.environment...)

			out, diagnostics, code := executeProviderCLI(c.Context(), migrationArguments(f, "up", "--migrations-dir", oneMigration(c, "applied")))

			c.Assert(code, qt.Equals, 2)
			c.Assert(diagnostics, qt.Matches, test.want)
			c.Assert(diagnostics, qt.Not(qt.Contains), "outcome is unknown")
			c.Assert(out+diagnostics, qt.Not(qt.Contains), fixtureCredential)
			c.Assert(tableHeld(c, f, "applied"), qt.IsFalse)
		})
	}
}

// TestProviderRefusedTagStore_FailurePath records a tag in a store the provider
// refuses. The error names the tag store and the reason.
func TestProviderRefusedTagStore_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := refusedStores(c, "tags")
	runProviderMigration(c, f, "up", "--migrations-dir", oneMigration(c, "applied"))

	_, diagnostics, code := executeProviderCLI(c.Context(), migrationArguments(f, "tag", "release"))

	c.Assert(code, qt.Equals, 2)
	c.Assert(diagnostics, qt.Contains, "provider migration tag store outcome is REJECTED: the store has another layout")
}

// TestProviderRefusedMigrationLog runs a migration whose log the provider
// refuses. The journal is best effort, so the migration applies, and the
// warning names the log and the reason.
func TestProviderRefusedMigrationLog(t *testing.T) {
	c := qt.New(t)
	f := refusedStores(c, "log")

	out, diagnostics, code := executeProviderCLI(c.Context(), migrationArguments(f, "up", "--migrations-dir", oneMigration(c, "applied")))

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	c.Assert(out+diagnostics, qt.Contains, "provider migration log outcome is REJECTED: the store has another layout")
	c.Assert(tableHeld(c, f, "applied"), qt.IsTrue)
}
