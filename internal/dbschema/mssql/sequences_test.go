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

// answeringSequences scripts the sequence read and answers every other catalog
// read with no rows.
func answeringSequences(rows [][]driver.Value) dbtest.QueryHandler {
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		if !strings.Contains(query, "sys.sequences") || !strings.Contains(query, "current_value") {
			return dbtest.QueryResult{}, nil
		}
		return dbtest.QueryResult{
			Columns: []string{"schema_name", "name", "type_name", "start_value", "increment", "minimum_value", "maximum_value",
				"current_value", "is_cycling", "is_cached", "cache_size"},
			Rows: rows,
		}, nil
	}
}

// TestReader_ReadsTheCounterOfASequence reads where each counter is beside the
// start. A sequence of a decimal type that counts past the 64-bit range is
// recorded by name, and the read goes on.
func TestReader_ReadsTheCounterOfASequence(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, answeringSequences([][]driver.Value{
		{"app", "wide", "decimal", "1", "1", "-" + strings.Repeat("9", 38), strings.Repeat("9", 38), "1", false, true, nil},
		{"dbo", "s", "int", "1000", "1", "-2147483648", "2147483647", "1014", false, true, int64(20)},
	}))

	live, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()

	c.Assert(err, qt.IsNil)
	c.Assert(live.Sequences, qt.DeepEquals, []catalog.Sequence{{
		Name: "s", DataType: "int", Start: new(int64(1000)), Increment: new(int64(1)),
		MinValue: new(int64(-2147483648)), MaxValue: new(int64(2147483647)), Cache: new(int64(20)), LastValue: new(int64(1014)),
	}})
	c.Assert(live.UnmodeledObjects, qt.DeepEquals, []catalog.UnmodeledObject{
		{Kind: "sequence", Schema: "app", Name: "wide", Reason: "it counts past the 64-bit range, which is all Ptah holds of a sequence"},
	})
}

func TestReaderCatalogTypes(t *testing.T) {
	c := qt.New(t)
	var queries []string
	db := dbtest.Open(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		queries = append(queries, query)
		return dbtest.QueryResult{}, nil
	})
	_, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()
	c.Assert(err, qt.IsNil)
	all := strings.Join(queries, " ")
	c.Check(strings.Contains(all, "sq.precision"), qt.IsTrue)
	c.Check(strings.Contains(all, "typ.is_user_defined"), qt.IsTrue)
	c.Check(strings.Contains(all, "vector_dimensions"), qt.IsFalse)
	c.Check(strings.Contains(all, "ep.class = 1 AND ep.major_id = c.object_id"), qt.IsTrue, qt.Commentf("catalog query must include ep.class = 1 AND ep.major_id = c.object_id"))
	c.Check(strings.Contains(all, "ep.class = 1 AND ep.major_id = t.object_id"), qt.IsTrue, qt.Commentf("catalog query must include ep.class = 1 AND ep.major_id = t.object_id"))
}

func TestCatalogPartitionBoundaryStyle(t *testing.T) {
	c := qt.New(t)
	var queries []string
	db := dbtest.Open(t, func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		queries = append(queries, query)
		return dbtest.QueryResult{}, nil
	})
	_, err := mssql.NewSQLServerReader(db.SQL, "").ReadSchema()
	c.Assert(err, qt.IsNil)
	all := strings.Join(queries, " ")
	c.Check(strings.Contains(all, "CONVERT(money, rv.value), 2)"), qt.IsTrue, qt.Commentf("catalog query must include CONVERT(money, rv.value), 2)"))
	c.Check(strings.Contains(all, "CONVERT(float, rv.value), 3)"), qt.IsTrue, qt.Commentf("catalog query must include CONVERT(float, rv.value), 3)"))
}
