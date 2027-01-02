//go:build integration

package providercli_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/planext"
	"ptah.run/internal/testutils"
	"ptah.run/migration/planner"
)

// objectContextCLI is the CLI over a fixture database that holds one table,
// served by the program whose planning service assesses native objects.
func objectContextCLI(c *qt.C, table string, environment ...string) providerCLI {
	c.Helper()
	spec := fixtureReleaseSpec(c, "operation-models", testutils.FixtureRelease{})
	spec.Environment = append(spec.Environment, append([]string{"FIXTURE_RENDER_MODE=object-context", "FIXTURE_STATEMENT_STYLE=honored"}, environment...)...)
	f := newProviderCLI(c, spec)
	writeSQLite(c, f.databasePath, `CREATE TABLE "`+table+`" ("id" INTEGER NOT NULL PRIMARY KEY, "code" TEXT)`)
	f.declare(c, "tables: {}\n")
	return f
}

// A read of selected schemas leaves out an object that reads one of their
// tables. The provider carries the object as the read's planning context, and
// its planning service refuses the drop of the table. From a provider that
// carries no such context, the same plan goes ahead.
func TestProviderPlanningContextOfAFilteredRead(t *testing.T) {
	t.Run("an object outside the read", func(t *testing.T) {
		c := qt.New(t)
		f := objectContextCLI(c, "input", "FIXTURE_CONTEXT_INVENTORY=true")

		_, diagnostics, code := f.run(c, c.Context(), "plan", "--schema-file", f.schemaPath, "--schemas", "main", "--output", f.planPath)

		c.Assert(code, qt.Equals, 2)
		c.Assert(diagnostics, qt.Contains, "Object elsewhere.reader outside the read reads table input")
	})
	t.Run("no context", func(t *testing.T) {
		c := qt.New(t)
		f := objectContextCLI(c, "input")
		c.Assert(f.plan(c), qt.Contains, `DROP TABLE \"input\";`)
	})
}

// A planning service that asks for outlines receives the name of each state
// of a table and none of its columns. One that does not receives the whole
// table. The service states what it read in a refusal.
func TestProviderPlanningTableOutlines(t *testing.T) {
	for _, test := range []struct {
		name        string
		environment []string
		want        string
	}{
		{name: "an outline", environment: []string{"FIXTURE_TABLE_OUTLINES=true"}, want: "The service read 0 columns of table reported"},
		{name: "the whole table", want: "The service read 1 columns of table reported"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			_, runtime := yamlProviderEnvironment(c, "operation-models", append(test.environment, "FIXTURE_RENDER_MODE=object-context"))
			diff := dependentDiff(c, runtime, "marker")
			diff.TablesRemoved[0].Name, diff.TablesRemoved[0].Current.Table.Name = "reported", "reported"

			_, err := planner.GenerateSchemaDiffRenderedPlan(c.Context(), runtime, diff, "fixture", planext.Options{Capabilities: unwrappedOperationTarget()})

			c.Assert(err, qt.ErrorMatches, test.want)
		})
	}
}
