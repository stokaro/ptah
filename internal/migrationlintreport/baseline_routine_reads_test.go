package migrationlintreport

// White-box testing required: baselineDependentsOf is unexported, and the
// dependents it returns are the baseline the drop rule reads. The routine
// readers are taken from a catalog built here so the case is the single-SELECT
// body shape, which an exported lint run cannot isolate without a PostgreSQL
// dev server.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/lintext"
	"ptah.run/internal/builtintest"
)

// TestBaselineDependentsOfNamesSingleSelectRoutineReader pins that a LANGUAGE
// sql function whose body is one SELECT is a dependent of the column it reads,
// and that a routine reading the same column through two output columns is
// named once.
func TestBaselineDependentsOfNamesSingleSelectRoutineReader(t *testing.T) {
	tests := []struct {
		name string
		body string
		want []lintext.BaselineDependent
	}{
		{
			name: "single output column",
			body: "SELECT email FROM users",
			want: []lintext.BaselineDependent{
				{Version: 1, Schema: "public", Table: "users", Column: "email", Dependent: "emails", Kind: "function"},
			},
		},
		{
			name: "one column read through several output columns",
			body: "SELECT email, upper(email) FROM users",
			want: []lintext.BaselineDependent{
				{Version: 1, Schema: "public", Table: "users", Column: "email", Dependent: "emails", Kind: "function"},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			schema := &catalog.Database{
				Tables: []catalog.Table{{
					Name: "users", Schema: "public", Type: "TABLE",
					Columns: []catalog.Column{
						{Name: "id", DataType: "bigint"},
						{Name: "email", DataType: "text"},
					},
				}},
				Functions: []catalog.Function{{
					Name: "emails", Language: "sql", Returns: "SETOF text", Body: test.body,
				}},
			}

			dependents, err := baselineDependentsOf(c.Context(), schema, 1, "postgres", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(dependents, qt.DeepEquals, test.want)
		})
	}
}
