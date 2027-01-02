//go:build integration

package providercli_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// The common-objects program states facts about its objects that a contract
// minor added under a feature of its own. Each fact changes what a command
// plans or prints, and without the feature the host would read the object
// another way.

// declaredCheckedView declares the view over items with a check option.
func declaredCheckedView(level string) string {
	return "tables:\n  items:\n    columns:\n      id: {type: INTEGER, not_null: true}\n" +
		"views:\n  positive:\n    body: SELECT id FROM items WHERE id > 0\n    with_check: " + level + "\n"
}

// The level of a view's check option reaches the provider, which keeps it, and
// a read reports it: a LOCAL view plans nothing again, and the same view
// declared CASCADED is a change.
func TestProviderViewCheckOption_HappyPath(t *testing.T) {
	c := qt.New(t)
	f := newProviderCLI(c, fixtureSpec(c, "common-objects", "FIXTURE_VIEW_CHECK_OPTIONS=true"))
	for _, level := range []string{"LOCAL", "CASCADED"} {
		f.declare(c, declaredCheckedView(level))
		c.Assert(f.plan(c), qt.Contains, `"outcome": "changes"`)
		f.success(c, "apply", "--plan", f.planPath, "--tx-mode", "none", "--auto-approve")

		kept, _ := f.keptCommonObjects(c)
		c.Assert(kept["check_options"], qt.DeepEquals, map[string]any{"positive": level})
		c.Assert(f.plan(c), qt.Contains, `"outcome": "no-changes"`)
	}
}

// A provider that does not list the feature reads a check option as
// CASCADED, so a LOCAL one is refused by the view instead of built stricter.
func TestProviderViewCheckOption_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := newProviderCLI(c, fixtureSpec(c, "common-objects"))
	f.declare(c, declaredCheckedView("LOCAL"))

	_, diagnostics, code := f.run(c, c.Context(), "plan", "--schema-file", f.schemaPath, "--output", f.planPath, "--format=json")

	c.Assert(code, qt.Equals, 2)
	c.Assert(diagnostics, qt.Contains, `WITH LOCAL CHECK OPTION of view "positive"`)
}

// The note that counts the roles a read leaves out gives the provider's reason
// where the provider states one, and the host's own words where it does not.
func TestProviderRoleScopeReason(t *testing.T) {
	for _, test := range []struct {
		name        string
		environment []string
		want        string
	}{
		{name: "a stated reason", environment: []string{"FIXTURE_ROLES_OUT_OF_SCOPE_REASON=they belong to the realm's parent database"},
			want: "note: 1 role Ptah manages on this server is not described, because they belong to the realm's parent database; "},
		{name: "no reason", want: "note: 1 role Ptah manages on this server is not described, because nothing in the inspected schemas refers to them; "},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := newProviderCLI(c, fixtureSpec(c, "common-objects", append(test.environment, "FIXTURE_ROLES_OUT_OF_SCOPE=outsider")...))

			_, diagnostics, code := f.run(c, c.Context(), "inspect", "--format", "json")

			c.Assert(code, qt.Equals, 0)
			c.Assert(diagnostics, qt.Contains, test.want)
			c.Assert(diagnostics, qt.Not(qt.Contains), "outsider")
		})
	}
}

// The start a read reports of a sequence is the value its counter gives out
// next, or the start the sequence was created with. Under the first reading a
// declared start the counter has passed is no change.
func TestProviderSequenceStartIsTheNextValue(t *testing.T) {
	for _, test := range []struct {
		name        string
		environment []string
		want        string
	}{
		{name: "the next value", environment: []string{"FIXTURE_SEQUENCE_START_IS_NEXT=true"}, want: `"outcome": "no-changes"`},
		{name: "the declared start", want: `"outcome": "changes"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			f := newProviderCLI(c, fixtureSpec(c, "common-objects", append(test.environment, "FIXTURE_SEQUENCE_OWNER=app", "FIXTURE_SEQUENCE_START=21")...))
			dir := c.TempDir()
			c.Assert(os.WriteFile(filepath.Join(dir, "sequence.go"), []byte(`package models

//ptah:schema:sequence name="items_seq" as="bigint" start="1" owned_by="app.items.id"
type Sequences struct{}
`), 0o600), qt.IsNil)

			c.Assert(f.success(c, "plan", "--root-dir", dir, "--output", f.planPath, "--format=json"), qt.Contains, test.want)
		})
	}
}
