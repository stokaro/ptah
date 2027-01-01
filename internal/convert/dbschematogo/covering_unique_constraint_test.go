package dbschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/dbschematogo"
)

// TestConvert_KeepsAColumnsUniqueThatHasAPayload describes a key the server
// named for its column as a constraint when it has an INCLUDE list, since the
// column's `unique = true` has no place for one. Described as the flag, the
// database differs from itself, and applying the description drops the list.
func TestConvert_KeepsAColumnsUniqueThatHasAPayload(t *testing.T) {
	for _, name := range []string{"customers_email_key", "email"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			schema := uniqueSchema(name)
			schema.Constraints[0].IncludeColumns = []string{"id"}

			database := must.Must(dbschematogo.ConvertDBSchemaToGoSchema(t.Context(), schema, "postgres", builtintest.Runtime()))

			c.Assert(database.Constraints, qt.HasLen, 1)
			c.Assert(database.Constraints[0].Name, qt.Equals, name)
			c.Assert(database.Constraints[0].IncludeColumns, qt.DeepEquals, []string{"id"})
			c.Assert(emailField(c, database).Unique, qt.IsFalse)
		})
	}
}
