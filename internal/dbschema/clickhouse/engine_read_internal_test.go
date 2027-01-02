package clickhouse

// White-box testing required: readTables owns the system-table query.
// This fixture isolates its property extraction from unrelated catalog reads.

import (
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/dbschema/dbtest"
)

const engineFullFixture = "ReplacingMergeTree(ver) PARTITION BY toYYYYMM(day) " +
	"ORDER BY (day, id) SAMPLE BY id TTL day + toIntervalDay(90) SETTINGS index_granularity = 4096"

func TestReadTables_CarriesEveryEngineClause(t *testing.T) {
	c := qt.New(t)

	db := dbtest.OpenOneConnection(t, engineTableServer)
	reader := NewClickHouseReader(db.SQL, "default")

	read, err := reader.readTables(t.Context(), "default", viewTables{}, reader.serverDefaults(t.Context()))
	tables := read.tables

	c.Assert(err, qt.IsNil)
	c.Assert(tables, qt.HasLen, 1)
	value, found, err := schemaext.FacetAs[*chschema.ObservedTable](tables[0].Facets, chschema.TableKind)
	c.Assert(err, qt.IsNil)
	c.Assert(found, qt.IsTrue)
	c.Assert(value, qt.DeepEquals, &chschema.ObservedTable{
		Engine: "ReplacingMergeTree(ver)", OrderBy: "day, id", PrimaryKey: "day, id",
		PartitionBy: "toYYYYMM(day)", SampleBy: "id", TTL: "day + toIntervalDay(90)", Settings: "index_granularity = 4096",
	})
	c.Assert(tables[0].Facets.TargetScope(chschema.TableKind), qt.DeepEquals, []string{"clickhouse"})
}

// engineTableServer answers the two reads readTables makes.
//
// The table arm is matched on the MergeTree predicate rather than on
// `system.tables` alone: the table query excludes a materialized view's inner
// storage by name, and that subquery mentions system.tables too.
func engineTableServer(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	switch {
	case strings.Contains(query, "FROM system.columns"):
		return dbtest.QueryResult{
			Columns: []string{
				"table", "name", "type", "default_kind", "default_expression",
				"position", "comment", "is_in_primary_key",
			},
			Rows: [][]driver.Value{
				{"events", "day", "Date", "", "", uint64(1), "", uint8(1)},
				{"events", "id", "UInt64", "", "", uint64(2), "", uint8(1)},
			},
		}, nil
	case strings.Contains(query, "engine_full, partition_key"):
		return dbtest.QueryResult{
			Columns: []string{
				"name", "comment", "sorting_key", "primary_key",
				"engine_full", "partition_key", "sampling_key", "create_table_query",
			},
			Rows: [][]driver.Value{
				{"events", "", "day, id", "day, id", engineFullFixture, "toYYYYMM(day)", "id",
					"CREATE TABLE default.events (`day` Date, `id` UInt64) ENGINE = " + engineFullFixture},
			},
		}, nil
	case strings.Contains(query, "FROM system.databases"):
		return dbtest.QueryResult{Columns: []string{"engine_full", "comment"}, Rows: [][]driver.Value{{"Atomic", ""}}}, nil
	default:
		return dbtest.QueryResult{}, fmt.Errorf("unexpected query: %s", query)
	}
}

// mergeTreeDefault answers the reader's read of the server's merge_tree
// default of allow_nullable_key with value.
func mergeTreeDefault(value string) dbtest.QueryResult {
	return dbtest.QueryResult{Columns: []string{"value"}, Rows: [][]driver.Value{{value}}}
}

// nullableKeyServer answers readTables for one MergeTree table whose sorting
// key holds the Nullable column d and whose SETTINGS name only
// index_granularity, on a server whose merge_tree default of
// allow_nullable_key is serverDefault.
func nullableKeyServer(serverDefault string) func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
	const engineFull = "MergeTree ORDER BY (id, d) SETTINGS index_granularity = 8192"
	return func(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		switch {
		case strings.Contains(query, "FROM system.merge_tree_settings"):
			return mergeTreeDefault(serverDefault), nil
		case strings.Contains(query, "FROM system.columns"):
			return dbtest.QueryResult{
				Columns: []string{"table", "name", "type", "default_kind", "default_expression", "position", "comment", "is_in_primary_key"},
				Rows: [][]driver.Value{
					{"t", "id", "Int32", "", "", uint64(1), "", uint8(1)},
					{"t", "d", "Nullable(Date)", "", "", uint64(2), "", uint8(1)},
				},
			}, nil
		case strings.Contains(query, "engine_full, partition_key"):
			return dbtest.QueryResult{
				Columns: []string{"name", "comment", "sorting_key", "primary_key", "engine_full", "partition_key", "sampling_key", "create_table_query"},
				Rows: [][]driver.Value{{"t", "", "id, d", "id, d", engineFull, "", "",
					"CREATE TABLE default.t (`id` Int32, `d` Nullable(Date)) ENGINE = " + engineFull}},
			}, nil
		case strings.Contains(query, "FROM system.databases"):
			return dbtest.QueryResult{Columns: []string{"engine_full", "comment"}, Rows: [][]driver.Value{{"Atomic", ""}}}, nil
		default:
			return dbtest.QueryResult{}, fmt.Errorf("unexpected query: %s", query)
		}
	}
}

// A table that relies on the server's merge_tree default for
// allow_nullable_key reads with the setting stated, and the same table on a
// server without the default reads with its settings as written. Measured on
// 26.3 with the default set in the server configuration, engine_full names no
// allow_nullable_key for such a table.
func TestReadTables_StatesTheServerDefaultOfAllowNullableKey(t *testing.T) {
	for _, test := range []struct{ name, serverDefault, want string }{
		{name: "the default on", serverDefault: "1", want: "index_granularity = 8192, allow_nullable_key = 1"},
		{name: "the default off", serverDefault: "0", want: "index_granularity = 8192"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(t, nullableKeyServer(test.serverDefault))
			reader := NewClickHouseReader(db.SQL, "default")

			read, err := reader.readTables(t.Context(), "default", viewTables{}, reader.serverDefaults(t.Context()))
			tables := read.tables

			c.Assert(err, qt.IsNil)
			c.Assert(tables, qt.HasLen, 1)
			value, _, err := schemaext.FacetAs[*chschema.ObservedTable](tables[0].Facets, chschema.TableKind)
			c.Assert(err, qt.IsNil)
			c.Assert(value.Settings, qt.Equals, test.want)
		})
	}
}
