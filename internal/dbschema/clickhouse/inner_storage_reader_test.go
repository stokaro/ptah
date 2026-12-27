package clickhouse_test

import (
	"bytes"
	"database/sql/driver"
	"log/slog"
	"slices"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// clickHouseIndexPresentReaderQuery answers like clickHouseViewReaderQuery,
// with no skipping index, so the index read is issued and its SQL can be
// inspected.
func clickHouseIndexPresentReaderQuery(
	query string,
	args []driver.NamedValue,
) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "FROM system.data_skipping_indices"):
		return dbtest.QueryResult{
			Columns: []string{"table", "name", "expr", "type_full", "granularity"},
		}, nil
	default:
		return clickHouseViewReaderQuery(query, args)
	}
}

// storageReaderQuery answers the reader of database analytics with the
// objects storage lists to the read of the views' storage, a MergeTree table
// for each name in tables, and one skipping index on each of those tables.
func storageReaderQuery(storage []catalogRow, tables []string) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil"):
			return storageQuery("analytics", storage...).result, nil
		case strings.Contains(query, "engine_full, partition_key"):
			rows := make([][]driver.Value, 0, len(tables))
			for _, table := range tables {
				rows = append(rows, []driver.Value{
					table, "", "x", "x", "MergeTree ORDER BY x SETTINGS index_granularity = 8192", "", "",
					"CREATE TABLE analytics.`" + table + "` (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192",
				})
			}
			return dbtest.QueryResult{Columns: []string{
				"name", "comment", "sorting_key", "primary_key",
				"engine_full", "partition_key", "sampling_key", "create_table_query",
			}, Rows: rows}, nil
		case strings.Contains(query, "FROM system.data_skipping_indices"):
			rows := make([][]driver.Value, 0, len(tables))
			for _, table := range tables {
				rows = append(rows, []driver.Value{table, "idx", "x", "minmax", uint64(1)})
			}
			return dbtest.QueryResult{Columns: []string{"table", "name", "expr", "type_full", "granularity"}, Rows: rows}, nil
		default:
			return clickHouseIndexPresentReaderQuery(query, args)
		}
	}
}

// TestReaderReadSchema_LeavesOutTheTablesTheServerKeepsForViews pins which
// tables the table read and the index read leave out as the server's own for
// a materialized view: the storage the view's stored statement names by UUID,
// whatever it is called, the storage named after the view where the statement
// names none, as for a refreshable view and in a database that gives every
// object the UUID of zeros, and the tables a refresh writes. A
// table named like a view's storage is the user's table and is read: the TO
// target of a view that owns no storage, and a table that took the name of a
// storage renamed away. Subtracted by name, either is missing from the read,
// and a plan creates a table that exists.
func TestReaderReadSchema_LeavesOutTheTablesTheServerKeepsForViews(t *testing.T) {
	tests := []struct {
		name    string
		storage []catalogRow
		tables  []string
		want    []string
	}{
		{
			name: "a storage renamed away and a table under its former name",
			storage: []catalogRow{
				withUUID(cleanupRow(".inner_id.u1", "MergeTree", ""), "u9"),
				storedAs(withUUID(cleanupRow("mv", "MaterializedView", ""), "u1"),
					"CREATE MATERIALIZED VIEW analytics.mv UUID 'u1' TO INNER UUID 's1' (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM analytics.src"),
				withUUID(cleanupRow("renamed", "MergeTree", ""), "s1"),
				withUUID(cleanupRow("src", "MergeTree", ""), "u4"),
			},
			tables: []string{".inner_id.u1", "renamed", "src"},
			want:   []string{".inner_id.u1", "src"},
		},
		{
			name: "a TO target named like the view's storage",
			storage: []catalogRow{
				withUUID(cleanupRow(".inner_id.u3", "MergeTree", ""), "s3"),
				withUUID(cleanupRow("mvc", "MaterializedView",
					"CREATE MATERIALIZED VIEW analytics.mvc UUID 'u3' TO analytics.`.inner_id.u3` (`x` UInt64) AS SELECT x FROM analytics.src"), "u3"),
				withUUID(cleanupRow("src", "MergeTree", ""), "u4"),
			},
			tables: []string{".inner_id.u3", "src"},
			want:   []string{".inner_id.u3", "src"},
		},
		{
			name:    "a storage named after the view where every object has the UUID of zeros",
			storage: ordinaryViewRows(),
			tables:  []string{".inner.mvo", ".inner.mvt", "src"},
			want:    []string{".inner.mvt", "src"},
		},
		{
			name: "the table a refresh writes",
			storage: []catalogRow{
				withUUID(cleanupRow(".inner_id.u1", "MergeTree", ""), "s1"),
				withUUID(cleanupRow(".tmp.inner_id.u1", "MergeTree", ""), "s7"),
				storedAs(withUUID(cleanupRow("mv", "MaterializedView", ""), "u1"),
					"CREATE MATERIALIZED VIEW analytics.mv UUID 'u1' REFRESH EVERY 1 HOUR (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM analytics.src"),
				withUUID(cleanupRow("src", "MergeTree", ""), "u4"),
			},
			tables: []string{".inner_id.u1", ".tmp.inner_id.u1", "src"},
			want:   []string{"src"},
		},
		{
			// The read of the tables runs after the read of the objects, so it
			// lists a table no object read before it named. The hash is the one
			// the server computes for the database and the table the refresh
			// writes; the last table has that shape with another hash.
			name: "the table a refresh is creating",
			storage: []catalogRow{
				withUUID(cleanupRow(".inner_id.7f3c6c1e-6a4e-4a55-9d0b-0c6a4d1b2f10", "MergeTree", ""), "s1"),
				storedAs(withUUID(cleanupRow("mv", "MaterializedView", ""), "7f3c6c1e-6a4e-4a55-9d0b-0c6a4d1b2f10"),
					"CREATE MATERIALIZED VIEW analytics.mv UUID '7f3c6c1e-6a4e-4a55-9d0b-0c6a4d1b2f10' REFRESH EVERY 1 HOUR (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM analytics.src"),
				withUUID(cleanupRow("src", "MergeTree", ""), "u4"),
			},
			tables: []string{"_tmp_replace_076aa9005c2be772_2c1d", "_tmp_replace_076aa9005c2be772_5c648ce86fc099f0", "_tmp_replace_176aa9005c2be772_2c1d", "src"},
			want:   []string{"_tmp_replace_176aa9005c2be772_2c1d", "src"},
		},
		{
			name: "the table a refresh is creating in a database whose name is quoted",
			storage: []catalogRow{
				storedAs(withUUID(cleanupRow("mv", "MaterializedView", ""), "7f3c6c1e-6a4e-4a55-9d0b-0c6a4d1b2f10"),
					"CREATE MATERIALIZED VIEW `analytics`.mv UUID '7f3c6c1e-6a4e-4a55-9d0b-0c6a4d1b2f10' REFRESH EVERY 1 HOUR TO analytics.dst (`x` UInt64) AS SELECT x FROM analytics.src"),
				withUUID(cleanupRow("src", "MergeTree", ""), "u4"),
			},
			tables: []string{"_tmp_replace_076aa9005c2be772_2c1d", "src"},
			want:   []string{"src"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, storageReaderQuery(test.storage, test.tables))

			schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

			c.Assert(err, qt.IsNil)
			var indexed []string
			for _, index := range schema.Indexes {
				indexed = append(indexed, index.TableName)
			}
			c.Assert(clickHouseTableNames(schema), qt.DeepEquals, test.want)
			c.Assert(slices.Compact(indexed), qt.DeepEquals, test.want)
		})
	}
}

// readOnlyStorageReaderQuery is storageReaderQuery on a session that refuses
// every setting, as readonly = 1 does with code 164: the read of the views'
// storage with its setting fails, and the read without it lists storage.
func readOnlyStorageReaderQuery(storage []catalogRow, tables []string) dbtest.QueryHandler {
	answer := storageReaderQuery(storage, tables)
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "show_table_uuid_in_table_create_query_if_not_nil"):
			return dbtest.QueryResult{}, &clickhousedriver.Exception{Code: 164, Message: "Cannot modify setting in readonly mode"}
		case query == strings.TrimSuffix(storageQuery("analytics").sql, storageSettingsClause):
			return storageQuery("analytics", storage...).result, nil
		default:
			return answer(query, args)
		}
	}
}

// TestReaderReadSchema_ReadsOnASessionThatMayNotSetTheStorageRead pins the read
// on a session that refuses the setting the read of the views' storage sets,
// as readonly = 1 refuses every setting with code 164: the read goes without
// it, and the storage of a view is the table under the name the server gave
// it. A read-only user describes a database through this path. Without the
// second read the whole read fails.
//
// The read warns, naming each view whose storage it knows only by name: mv,
// and not mvt, which writes TO a table and owns no storage.
func TestReaderReadSchema_ReadsOnASessionThatMayNotSetTheStorageRead(t *testing.T) {
	c := qt.New(t)
	storage := []catalogRow{
		withUUID(cleanupRow(".inner_id.u1", "MergeTree", ""), "s1"),
		storedAs(withUUID(cleanupRow("mv", "MaterializedView", ""), "u1"),
			"CREATE MATERIALIZED VIEW analytics.mv UUID 'u1' (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM analytics.src"),
		storedAs(withUUID(cleanupRow("mvt", "MaterializedView", ""), "u2"),
			"CREATE MATERIALIZED VIEW analytics.mvt UUID 'u2' TO analytics.src (`x` UInt64) AS SELECT x FROM analytics.src"),
		withUUID(cleanupRow("src", "MergeTree", ""), "u4"),
	}
	db := dbtest.OpenOneConnection(t, readOnlyStorageReaderQuery(storage, []string{".inner_id.u1", "src"}))
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(clickHouseTableNames(schema), qt.DeepEquals, []string{"src"})
	c.Assert(logged.String(), qt.Matches, `(?s)time=\S+ level=WARN msg="clickhouse: the session refused `+
		`show_table_uuid_in_table_create_query_if_not_nil, so the read takes the storage of these materialized views `+
		`by the name the server gave it; .*" database=analytics views=\[mv\] error=".*code: 164.*"\n`)
}

// TestReaderReadSchema_DoesNotWarnOnASessionThatSetsTheStorageRead reads the
// same views on a session that sets the read's setting: the read knows each
// storage by its UUID and warns about nothing.
func TestReaderReadSchema_DoesNotWarnOnASessionThatSetsTheStorageRead(t *testing.T) {
	c := qt.New(t)
	storage := []catalogRow{
		withUUID(cleanupRow(".inner_id.u1", "MergeTree", ""), "s1"),
		storedAs(withUUID(cleanupRow("mv", "MaterializedView", ""), "u1"),
			"CREATE MATERIALIZED VIEW analytics.mv UUID 'u1' TO INNER UUID 's1' (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM analytics.src"),
		withUUID(cleanupRow("src", "MergeTree", ""), "u4"),
	}
	db := dbtest.OpenOneConnection(t, storageReaderQuery(storage, []string{".inner_id.u1", "src"}))
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	schema, err := clickhouse.NewClickHouseReader(db.SQL, "analytics").ReadSchemaContext(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(clickHouseTableNames(schema), qt.DeepEquals, []string{"src"})
	c.Assert(logged.String(), qt.Equals, "")
}

// clickHouseTableNames returns the names of the tables a read reported, in the
// order the reader produced them.
func clickHouseTableNames(schema *catalog.Database) []string {
	names := make([]string, 0, len(schema.Tables))
	for _, table := range schema.Tables {
		names = append(names, table.Name)
	}
	return names
}
