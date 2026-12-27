package mssql_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mssql"
)

func TestReader_SeparatesRowstoreAndUnmodeledIndexes(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, sqlServerIndexKindCatalog(c))
	live, err := mssql.NewSQLServerReader(db.SQL, "dbo").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(live.Indexes, qt.HasLen, 1)
	c.Assert(live.Indexes[0].Name, qt.Equals, "by_date")
	c.Assert(live.UnmodeledObjects, qt.DeepEquals, []catalog.UnmodeledObject{
		{Kind: "index", Table: "events", Name: "by_data", Reason: "Ptah does not model XML indexes"},
		{Kind: "index", Table: "events", Name: "by_location", Reason: "Ptah does not model SPATIAL indexes"},
		{Kind: "index", Table: "events", Name: "combined", Reason: "Ptah does not model NONCLUSTERED COLUMNSTORE indexes"},
	})
}

func sqlServerIndexKindCatalog(c *qt.C) dbtest.QueryHandler {
	c.Helper()
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "AND (ic.key_ordinal > 0 OR ic.is_included_column = 1)"):
			c.Check(query, qt.Contains, "i.type IN (1, 2)")
			return dbtest.QueryResult{
				Columns: []string{"schema", "table", "name", "unique", "primary", "column", "included", "descending", "predicate", "clustered"},
				Rows:    [][]driver.Value{{"dbo", "events", "by_date", false, false, "date", false, false, "", false}},
			}, nil
		case strings.Contains(query, "i.type NOT IN (0, 1, 2)"):
			return dbtest.QueryResult{
				Columns: []string{"schema", "table", "name", "type"},
				Rows: [][]driver.Value{
					{"dbo", "events", "by_data", "XML"},
					{"dbo", "events", "by_location", "SPATIAL"},
					{"dbo", "events", "combined", "NONCLUSTERED COLUMNSTORE"},
				},
			}, nil
		}
		return dbtest.QueryResult{}, nil
	}
}
