package clickhouse_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/readscope"
)

func dictionaryQuery(q string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	if strings.Contains(q, "SELECT name, engine FROM system.tables") {
		return dbtest.QueryResult{Columns: []string{"name", "engine"}, Rows: [][]driver.Value{{"d", "Dictionary"}}}, nil
	}
	return tablesOf([]driver.Value{"d", "", "", "", "", "", "", "CREATE DICTIONARY analytics.d (id UInt64, n String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't')) LAYOUT(HASHED()) LIFETIME(300)"})(q, args)
}

func TestReadDictionary(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, dictionaryQuery)
	got, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(readscope.Snapshot(t.Context()))
	c.Assert(err, qt.IsNil)
	c.Assert(got.Dictionaries, qt.HasLen, 1)
	c.Assert(got.Dictionaries[0].Name, qt.Equals, "d")
	c.Assert(got.Dictionaries[0].Lifetime, qt.Equals, "300")
	c.Assert(got.UnreadTables, qt.HasLen, 0)
}
