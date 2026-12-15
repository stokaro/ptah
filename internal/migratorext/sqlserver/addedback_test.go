package sqlserver_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/sqlserver"
)

func TestAddedBackChecksTheNumberOfEquivalentConstraints_FailurePath(t *testing.T) {
	c := qt.New(t)
	const definition = "C ([n]>(0)) 00"
	queries := []struct {
		fragment string
		result   dbtest.QueryResult
	}{
		{"AND SCHEMA_NAME(t.schema_id)", dbtest.QueryResult{
			Columns: []string{"table", "definition", "name", "qualified"},
			Rows: [][]driver.Value{
				{"42", definition, "CK__items__n__1", "dbo.items"},
				{"42", definition, "CK__items__n__2", "dbo.items"},
			},
		}},
		{"FROM sys.tables AS t WHERE t.object_id", dbtest.QueryResult{
			Columns: []string{"qualified"}, Rows: [][]driver.Value{{"dbo.items"}},
		}},
		{"ORDER BY 4", dbtest.QueryResult{
			Columns: []string{"table", "definition", "name", "qualified"},
			Rows:    [][]driver.Value{{"42", definition, "CK__items__n__2", "dbo.items"}},
		}},
	}
	db := dbtest.OpenOneConnection(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		c.Assert(queries, qt.Not(qt.HasLen), 0)
		want := queries[0]
		queries = queries[1:]
		c.Check(query, qt.Contains, want.fragment)
		return want.result, nil
	})
	guard := sqlserver.Services().AddedBack
	ref := migratorext.AddedBackRef{Schema: "dbo", Table: "items", Name: "CK__items__n__1", GeneratedName: true}

	states, err := guard.Before(c.Context(), db.SQL, []migratorext.AddedBackRef{ref})
	c.Assert(err, qt.IsNil)
	c.Assert(states, qt.HasLen, 1)
	outcome, err := guard.After(c.Context(), db.SQL, states[0])

	c.Assert(err, qt.IsNil)
	c.Assert(outcome, qt.DeepEquals, migratorext.AddedBackOutcome{Origin: "dbo.items"})
	c.Assert(queries, qt.HasLen, 0)
}
