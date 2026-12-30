package mssql_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mssql"
)

func specialIndexQuery(q string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(q, "idx.type IN (3,4,5,6)"):
		return dbtest.QueryResult{Columns: []string{"schema", "table", "name", "type", "column", "predicate", "scheme"}, Rows: [][]driver.Value{
			{"dbo", "facts", "cci", 5, "", "", ""}, {"dbo", "d", "ncci", 6, "a", "", ""}, {"dbo", "d", "xi", 3, "x", "", ""}, {"dbo", "d", "si", 4, "g", "", "GEOGRAPHY_AUTO_GRID"},
		}}, nil
	case strings.Contains(q, "SELECT fc.name,fc.is_default,"):
		return dbtest.QueryResult{Columns: []string{"catalog", "default", "schema", "table", "key", "primary", "column", "typed", "semantic"}, Rows: [][]driver.Value{
			{"c", true, "dbo", "d", "d_pk", true, "t", 0, 0},
		}}, nil
	case strings.Contains(q, "i.name, i.type_desc"):
		return dbtest.QueryResult{Columns: []string{"schema", "table", "name", "type"}, Rows: [][]driver.Value{
			{"dbo", "facts", "cci", "CLUSTERED COLUMNSTORE"}, {"dbo", "d", "ncci", "NONCLUSTERED COLUMNSTORE"}, {"dbo", "d", "xi", "XML"}, {"dbo", "d", "si", "SPATIAL"},
		}}, nil
	}
	return dbtest.QueryResult{}, nil
}

func TestSQLServerSpecialIndexRead(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, specialIndexQuery)
	got, err := mssql.NewSQLServerReader(db.SQL, "dbo").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(got.Indexes, qt.HasLen, 4)
	c.Assert(got.Indexes[0].Method, qt.Equals, "CLUSTERED COLUMNSTORE")
	c.Assert(got.Indexes[0].Columns, qt.HasLen, 0)
	c.Assert(got.Indexes[1].Method, qt.Equals, "NONCLUSTERED COLUMNSTORE")
	c.Assert(got.Indexes[2].Method, qt.Equals, "PRIMARY XML")
	c.Assert(got.Indexes[3].Method, qt.Equals, "SPATIAL GEOGRAPHY_AUTO_GRID")
	c.Assert(got.FullTextCatalogs, qt.HasLen, 1)
	c.Assert(got.FullTextIndexes, qt.HasLen, 1)
	c.Assert(got.FullTextIndexes[0].Key, qt.Equals, "d_pk")
	c.Assert(got.UnmodeledObjects, qt.HasLen, 0)
}
