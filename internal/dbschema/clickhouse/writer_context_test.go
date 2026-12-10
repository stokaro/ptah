package clickhouse_test

import (
	"context"
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

func TestWriterDropAllTables_CanceledContext(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, emptyClickHouseCleanupQuery)
	writer := clickhouse.NewClickHouseWriter(db.SQL, "default")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := writer.DropAllTables(ctx)

	c.Assert(err, qt.ErrorIs, context.Canceled)
	c.Assert(db.QueryCount(), qt.Equals, 0)
}

func emptyClickHouseCleanupQuery(
	_ string,
	_ []driver.NamedValue,
) (dbtest.QueryResult, error) {
	return dbtest.QueryResult{}, nil
}
