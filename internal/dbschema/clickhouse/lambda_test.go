package clickhouse_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

func lambdaQuery(c *qt.C) dbtest.QueryHandler {
	c.Helper()
	return func(q string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		if strings.Contains(q, "FROM system.functions") {
			c.Assert(q, qt.Contains, "origin = 'SQLUserDefined'")
			return dbtest.QueryResult{Columns: []string{"name", "create_query"}, Rows: [][]driver.Value{{"f", "CREATE FUNCTION f AS x -> x + 1"}}}, nil
		}
		return clickHouseViewReaderQuery(q, args)
	}
}

func TestReadSQLFunctions(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, lambdaQuery(c))
	got, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(got.Functions, qt.DeepEquals, []catalog.Function{{Name: "f", Body: "x -> x + 1"}})
}
