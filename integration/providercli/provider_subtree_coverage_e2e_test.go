//go:build integration

package providercli_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// A read of a provider may leave schemas out, such as the directories its
// engine keeps for itself, and say so with a subtree region. The docfix store
// holds the collections, and FIXTURE_UNREAD_SCHEMAS names the schemas its read
// leaves out, with all below them.

// TestProviderSubtreeCoverage plans and applies a schema against a store with
// collections in schemas the read leaves out. A collection declared in a schema
// that does not exist is created, because the read claims every schema below
// the root. Nothing is planned in the schemas left out: a collection the store
// holds there is not removed, though no document declares it, and one declared
// there is reported as undecided and not created.
func TestProviderSubtreeCoverage(t *testing.T) {
	c := qt.New(t)
	f := newDocfixCLI(c, "FIXTURE_UNREAD_SCHEMAS=private")
	f.write(c, "store.json", `{"collections": {
		"app\u0000events": {"schema": "app", "name": "events", "capacity": 10, "instance": "one"},
		"app\u0000stale": {"schema": "app", "name": "stale", "capacity": 1, "instance": "two"},
		"private\u0000held": {"schema": "private", "name": "held", "capacity": 2, "instance": "three"},
		"private/team\u0000held": {"schema": "private/team", "name": "held", "capacity": 3, "instance": "four"}}}`)
	path := f.write(c, "schema.hcl", "collection \"app\" \"events\" {\n  capacity = 10\n}\n\ncollection \"app/fresh/nested\" \"audit\" {\n  capacity = 5\n}\n\n"+
		"collection \"private/team\" \"declared\" {\n  capacity = 7\n}\n")

	_, diagnostics, code := f.run(c, "schema", "apply", "--db-url", f.address(""), "--schema-file", path, "--tx-mode", "none", "--auto-approve")

	c.Assert(code, qt.Equals, 0, qt.Commentf("%s", diagnostics))
	c.Assert(diagnostics, qt.Contains, "private/team.declared could not be compared between the database and the desired schema: the read leaves its schema out")
	c.Assert(f.collections(c), qt.DeepEquals, []string{"app.events=10", "app/fresh/nested.audit=5", "private.held=2", "private/team.held=3"})
}
