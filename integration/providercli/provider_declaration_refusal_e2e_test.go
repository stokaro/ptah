//go:build integration

package providercli_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/atlasschema"
)

// refusedTableSchema declares the table the schema-validation fixture refuses.
// The fixture names the table in its diagnostic's object and writes a reason
// that does not name it, as a provider whose validation runs its table
// creation rules does.
const refusedTableSchema = "tables:\n  invalid:\n    columns:\n      id: {type: INTEGER, primary: true, not_null: true}\n"

// refusedTableText is the refusal each command prints: the table, then the
// provider's reason.
const refusedTableText = `compare database schema: table "invalid": Fixture refuses this declaration`

// A provider that refuses a declared table in its schema validation puts the
// table in the diagnostic's object. A plan, a dry run and an apply each print
// the refusal with the table in front of the provider's reason, exit non-zero
// and create nothing.
func TestProviderRefusedDeclarationNamesTheTable_FailurePath(t *testing.T) {
	spec := fixtureSpec(qt.New(t), "schema-validation")
	for _, tc := range []struct {
		name string
		verb string
		args []string
	}{
		{name: "plan", verb: "plan", args: []string{"--dry-run"}},
		{name: "apply dry run", verb: "apply", args: []string{"--dry-run"}},
		{name: "apply", verb: "apply", args: []string{"--auto-approve", "--tx-mode", "none"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			f := newProviderCLI(c, spec)
			f.declare(c, refusedTableSchema)

			_, diagnostics, code := f.run(c, c.Context(), tc.verb, append([]string{"--schema-file", f.schemaPath}, tc.args...)...)

			c.Assert(code, qt.Not(qt.Equals), 0)
			c.Assert(diagnostics, qt.Contains, refusedTableText)
			c.Assert(databaseTables(c, f.databasePath, "invalid"), qt.HasLen, 0)
		})
	}
}

// The --format json report of the same apply is a refusal of the declaration, and
// its error message names the table.
func TestProviderRefusedDeclarationReport_FailurePath(t *testing.T) {
	c := qt.New(t)
	f := newProviderCLI(c, fixtureSpec(c, "schema-validation"))
	f.declare(c, refusedTableSchema)

	out, diagnostics, code := f.run(c, c.Context(), "apply", "--schema-file", f.schemaPath, "--auto-approve", "--tx-mode", "none", "--format=json")

	c.Assert(code, qt.Equals, 2, qt.Commentf("%s", diagnostics))
	report := applyReport(c, out)
	c.Assert(report.Outcome, qt.Equals, atlasschema.ApplyOutcomeRefused)
	c.Assert(refusalCode(report), qt.Equals, atlasschema.RefusalDeclarationRefused)
	c.Assert(report.Error.Message, qt.Contains, refusedTableText)
}
