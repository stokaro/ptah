package migrationlintreport

import (
	qt "github.com/frankban/quicktest"
	"testing"

	"ptah.run/catalog"
	"ptah.run/internal/builtintest"
)

// The public report reads this catalog from a replay database. The fixture
// isolates routine lineage and makes duplicate output edges observable
// before the report groups readers by name.
func TestBaselineDependents_MultipleResultsOfOneRoutine(t *testing.T) {
	c := qt.New(t)
	schema := &catalog.Database{
		Tables:    []catalog.Table{{Name: "users", Columns: []catalog.Column{{Name: "email", DataType: "text"}}}},
		Functions: []catalog.Function{{Name: "emails", Language: "sql", Returns: "record", Body: "SELECT email AS first, email AS second FROM users"}},
	}
	deps, err := baselineDependentsOf(c.Context(), schema, 2, "postgres", builtintest.Runtime())
	c.Assert(err, qt.IsNil)
	c.Assert(deps, qt.HasLen, 1)
	c.Assert(deps[0].Table, qt.Equals, "users")
	c.Assert(deps[0].Column, qt.Equals, "email")
	c.Assert(deps[0].Kind, qt.Equals, "function")
	c.Assert(deps[0].Dependent, qt.Equals, "emails")
}
