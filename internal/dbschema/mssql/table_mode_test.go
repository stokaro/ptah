package mssql_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mssql"
)

func tableModeQuery(q string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(q, "q.is_memory_optimized,q.is_node"):
		return dbtest.QueryResult{Columns: []string{"schema", "table", "memory", "node", "edge", "start", "end", "hidden_start", "hidden_end", "history_schema", "history", "retention", "unit"}, Rows: [][]driver.Value{
			{"dbo", "price", false, false, false, "valid_from", "valid_to", true, false, "dbo", "price_history", 3, "MONTH"},
			{"dbo", "other", true, false, false, "", "", false, false, "", "", -1, ""},
		}}, nil
	case strings.Contains(q, "t.temporal_type, COALESCE"):
		return dbtest.QueryResult{Columns: temporalColumns, Rows: [][]driver.Value{
			{"dbo", "price", 2, "dbo", "price_history"}, {"dbo", "price_history", 1, "dbo", "price"},
		}}, nil
	}
	return answeringThreeTables(q, args)
}

func TestSQLServerTableModeRead(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, tableModeQuery)
	got, err := mssql.NewSQLServerReader(db.SQL, "dbo").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(got.Tables, qt.HasLen, 2)
	c.Assert(got.Tables[0].Mode.MemoryOptimized, qt.IsTrue)
	c.Assert(got.Tables[1].Mode.Period.HistoryTable, qt.Equals, "price_history")
	c.Assert(got.Tables[1].Mode.Period.HiddenStart, qt.IsTrue)
	c.Assert(got.Tables[1].Mode.Period.Retention, qt.Equals, 3)
}
