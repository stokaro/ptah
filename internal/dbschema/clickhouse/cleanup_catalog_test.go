package clickhouse_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// unreadCleanupObjectsQuery is the catalog query of the cleanup plan, spelled
// out so the test pins the engines it leaves to the reader.
const unreadCleanupObjectsQuery = `
	SELECT database, name, engine, create_table_query
	FROM system.tables
	WHERE database = if(? = '', currentDatabase(), ?)
	  AND is_temporary = 0
	  AND NOT (
	engine LIKE '%MergeTree'
	OR engine = 'Memory'
	OR engine = 'Log'
	OR engine = 'TinyLog'
	OR engine = 'StripeLog'
)
	  AND engine NOT IN ('View', 'MaterializedView')
	ORDER BY name
`

// TestCleanupCatalogObjects_HappyPath pins the plan rows of the objects
// DropAllTables drops and the reader does not describe, each with the
// statement the reset drops it with: a dictionary and a table of the
// Dictionary engine report the same engine and differ in their statements.
// The storage table of a materialized view in an Atomic database, named after
// the view's UUID, is a table its view owns; the storage of a view in an
// Ordinary database, whose UUID is all zeros, is not derived.
func TestCleanupCatalogObjects_HappyPath(t *testing.T) {
	c := qt.New(t)
	args := []driver.NamedValue{{Ordinal: 1, Value: "ptah_test"}, {Ordinal: 2, Value: "ptah_test"}}
	queries := []sqlMockQuery{
		{
			sql:  unreadCleanupObjectsQuery,
			args: args,
			result: dbtest.QueryResult{
				Columns: []string{"database", "name", "engine", "create_table_query"},
				Rows: [][]driver.Value{
					{"ptah_test", "live", "LiveView", "CREATE LIVE VIEW ptah_test.live AS SELECT 1"},
					{"ptah_test", "lookup", "Dictionary", "CREATE DICTIONARY ptah_test.lookup (id UInt64) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT())"},
					{"ptah_test", "lookup_table", "Dictionary", "CREATE TABLE ptah_test.lookup_table (id UInt64) ENGINE = Dictionary(ptah_test.lookup)"},
					{"ptah_test", "merged", "Merge", "CREATE TABLE ptah_test.merged (id UInt64) ENGINE = Merge(ptah_test, '^t$')"},
				},
			},
		},
		{
			sql:  cleanupObjectsQuery,
			args: args,
			result: dbtest.QueryResult{
				Columns: cleanupObjectsColumns,
				Rows: [][]driver.Value{
					cleanupRow(".inner.ordinary", "MergeTree", "CREATE TABLE ptah_test.`.inner.ordinary` (id UInt64) ENGINE = MergeTree ORDER BY id"),
					cleanupRow(".inner_id.u1", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u1` (id UInt64) ENGINE = MergeTree ORDER BY id"),
					withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mv (id UInt64) ENGINE = MergeTree ORDER BY id AS SELECT id FROM ptah_test.t"), "u1"),
					cleanupRow("ordinary", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.ordinary (id UInt64) ENGINE = MergeTree ORDER BY id AS SELECT id FROM ptah_test.t"),
					cleanupRow("t", "MergeTree", "CREATE TABLE ptah_test.t (id UInt64) ENGINE = MergeTree ORDER BY id"),
				},
			},
		},
	}
	db := openClickHouseSQLMock(t, c, queries, nil)

	objects, err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").CleanupCatalog().Objects(t.Context(), db.SQL, "ptah_test")

	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.DeepEquals, []dbreset.CleanupObject{
		{Kind: "view", Schema: "ptah_test", Name: "live", Statement: "DROP VIEW IF EXISTS `ptah_test`.`live` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{Kind: "dictionary", Schema: "ptah_test", Name: "lookup", Statement: "DROP DICTIONARY IF EXISTS `ptah_test`.`lookup` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{Kind: "table", Schema: "ptah_test", Name: "lookup_table", Statement: "DROP TABLE IF EXISTS `ptah_test`.`lookup_table` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{Kind: "table", Schema: "ptah_test", Name: "merged", Statement: "DROP TABLE IF EXISTS `ptah_test`.`merged` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{
			Kind: "table", Schema: "ptah_test", Table: "mv", Name: ".inner_id.u1", Implicit: true,
			Statement: "DROP TABLE IF EXISTS `ptah_test`.`.inner_id.u1` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0",
		},
	})
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

// TestCleanupCatalogViewDepths_HappyPath pins the depth the cleanup plan
// orders every object by: the order DropAllTables drops in, the first with the
// greatest depth. A materialized view's storage table goes first, though the
// listing names it last. The Dictionary-engine table goes before the
// dictionary it reads, and the dictionary before the table it reads, though a
// dictionary's kind sorts before a table's.
func TestCleanupCatalogViewDepths_HappyPath(t *testing.T) {
	c := qt.New(t)
	args := []driver.NamedValue{{Ordinal: 1, Value: "ptah_test"}, {Ordinal: 2, Value: "ptah_test"}}
	queries := []sqlMockQuery{{
		sql:  cleanupObjectsQuery,
		args: args,
		result: dbtest.QueryResult{
			Columns: cleanupObjectsColumns,
			Rows: [][]driver.Value{
				cleanupRow("lookup", "Dictionary", "CREATE DICTIONARY ptah_test.lookup (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'source')) LIFETIME(0) LAYOUT(FLAT())", "lookup_table"),
				cleanupRow("lookup_table", "Dictionary", "CREATE TABLE ptah_test.lookup_table (id UInt64, v String) ENGINE = Dictionary(ptah_test.lookup)"),
				withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mv (id UInt64) ENGINE = MergeTree ORDER BY id AS SELECT id FROM ptah_test.source"), "u1"),
				cleanupRow("source", "MergeTree", "CREATE TABLE ptah_test.source (id UInt64, v String) ENGINE = MergeTree ORDER BY id", "lookup"),
				cleanupRow("v", "View", "CREATE VIEW ptah_test.v AS SELECT id FROM ptah_test.source"),
				cleanupRow(".inner_id.u1", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u1` (id UInt64) ENGINE = MergeTree ORDER BY id"),
			},
		},
	}}
	db := openClickHouseSQLMock(t, c, queries, nil)

	depths, err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").CleanupCatalog().ViewDepths(t.Context(), db.SQL, "ptah_test")

	c.Assert(err, qt.IsNil)
	c.Assert(depths, qt.DeepEquals, []dbreset.ViewDepth{
		{Kind: "table", Name: ".inner_id.u1", Depth: 6},
		{Kind: "materialized_view", Name: "mv", Depth: 5},
		{Kind: "view", Name: "v", Depth: 4},
		{Kind: "table", Name: "lookup_table", Depth: 3},
		{Kind: "dictionary", Name: "lookup", Depth: 2},
		{Kind: "table", Name: "source", Depth: 1},
	})
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}
