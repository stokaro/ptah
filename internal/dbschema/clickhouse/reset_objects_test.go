package clickhouse_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// TestWriterResetObjects_ListsATableNamedLikeAViewStorage pins what the list
// of a reset's objects leaves out as going with its view: the storage the
// view's statement names, and nothing else. A user's table whose name begins
// with ".inner" is dropped by the reset like any other table, so the list
// names it: left out, the reset drops a table nobody was told about.
func TestWriterResetObjects_ListsATableNamedLikeAViewStorage(t *testing.T) {
	c := qt.New(t)
	rows := []catalogRow{
		inDatabase(withUUID(cleanupRow(".inner.user", "MergeTree", "CREATE TABLE analytics.`.inner.user` (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u7"), "analytics"),
		inDatabase(withUUID(cleanupRow(".inner_id.u1", "MergeTree", "CREATE TABLE analytics.`.inner_id.u1` (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "s1"), "analytics"),
		inDatabase(storedAs(withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW analytics.mv (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM analytics.src"), "u1"),
			"CREATE MATERIALIZED VIEW analytics.mv UUID 'u1' TO INNER UUID 's1' (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM analytics.src"), "analytics"),
		inDatabase(withUUID(cleanupRow("src", "MergeTree", "CREATE TABLE analytics.src (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u4"), "analytics"),
	}
	listed := make([][]driver.Value, 0, len(rows))
	for _, row := range rows {
		listed = append(listed, []driver.Value{row.name, row.engine, row.createSQL})
	}
	queries := []sqlMockQuery{
		storageQuery("analytics", rows...),
		{
			sql:    databaseRealmObjectsQuery,
			args:   []driver.NamedValue{{Ordinal: 1, Value: "analytics"}},
			result: dbtest.QueryResult{Columns: []string{"name", "engine", "create_table_query"}, Rows: listed},
		},
	}
	db := openClickHouseSQLMock(t, c, queries, nil)

	objects, err := clickhouse.NewClickHouseWriter(db.SQL, "analytics").ResetObjects(t.Context(), dbreset.Scope{})

	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.DeepEquals, []dbreset.Object{
		{Kind: "table", Schema: "analytics", Name: ".inner.user"},
		{Kind: "materialized view", Schema: "analytics", Name: "mv"},
		{Kind: "table", Schema: "analytics", Name: "src"},
	})
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}
