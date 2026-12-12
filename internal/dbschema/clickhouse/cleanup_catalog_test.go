package clickhouse_test

import (
	"database/sql/driver"
	"slices"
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
// The storage table of a materialized view whose stored statement carries an
// engine, named after the view's UUID in an Atomic database, is a table its
// view owns. A view whose stored statement carries a TO target owns no
// storage, even where the user named the target as the server names the
// storage, so the selection keeps or drops that table on its own.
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
					cleanupRow(".inner_id.u1", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u1` (id UInt64) ENGINE = MergeTree ORDER BY id"),
					cleanupRow(".inner_id.u3", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u3` (id UInt64) ENGINE = MergeTree ORDER BY id"),
					withUUID(cleanupRow("crafted", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.crafted TO ptah_test.`.inner_id.u3` (`id` UInt64) AS SELECT id FROM ptah_test.t"), "u3"),
					withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mv (id UInt64) ENGINE = MergeTree ORDER BY id AS SELECT id FROM ptah_test.t"), "u1"),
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

// TestCleanupCatalogObjects_HappyPathOrdinary pins the storage of a
// materialized view in an Ordinary database, which gives every object the
// UUID of zeros and names the storage after the view: ".inner.mvo" is the
// table mvo owns. ".inner.mvt" is the TO target of mvt, a table the user
// created under the name a storage-owning view of that name would give it,
// and mvt owns no storage.
func TestCleanupCatalogObjects_HappyPathOrdinary(t *testing.T) {
	c := qt.New(t)
	args := []driver.NamedValue{{Ordinal: 1, Value: "ptah_test"}, {Ordinal: 2, Value: "ptah_test"}}
	queries := []sqlMockQuery{
		{
			sql:    unreadCleanupObjectsQuery,
			args:   args,
			result: dbtest.QueryResult{Columns: []string{"database", "name", "engine", "create_table_query"}},
		},
		{
			sql:    cleanupObjectsQuery,
			args:   args,
			result: dbtest.QueryResult{Columns: cleanupObjectsColumns, Rows: ordinaryViewRows()},
		},
	}
	db := openClickHouseSQLMock(t, c, queries, nil)

	objects, err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").CleanupCatalog().Objects(t.Context(), db.SQL, "ptah_test")

	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.DeepEquals, []dbreset.CleanupObject{{
		Kind: "table", Schema: "ptah_test", Table: "mvo", Name: ".inner.mvo", Implicit: true,
		Statement: "DROP TABLE IF EXISTS `ptah_test`.`.inner.mvo` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0",
	}})
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

// TestCleanupCatalogObjects_HappyPathViewNamedLikeAKeyword pins the storage of
// a materialized view whose name and database are keywords of the storage
// clause. The server stores a view or database named to without quotes on
// 24.10 and 26.11, and one named as on 24.10, so the stored statement reads
// `CREATE MATERIALIZED VIEW to.to (...) ENGINE = ...`. Each view still owns
// the storage its UUID names: read as `TO .to`, the statement would give the
// view a target and leave the storage to DROP VIEW, which a server drop limit
// refuses.
func TestCleanupCatalogObjects_HappyPathViewNamedLikeAKeyword(t *testing.T) {
	c := qt.New(t)
	args := []driver.NamedValue{{Ordinal: 1, Value: "to"}, {Ordinal: 2, Value: "to"}}
	queries := []sqlMockQuery{
		{
			sql:    unreadCleanupObjectsQuery,
			args:   args,
			result: dbtest.QueryResult{Columns: []string{"database", "name", "engine", "create_table_query"}},
		},
		{
			sql:  cleanupObjectsQuery,
			args: args,
			result: dbtest.QueryResult{
				Columns: cleanupObjectsColumns,
				Rows: [][]driver.Value{
					inDatabase(cleanupRow(".inner_id.u1", "MergeTree", "CREATE TABLE to.`.inner_id.u1` (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192"), "to"),
					inDatabase(cleanupRow(".inner_id.u2", "MergeTree", "CREATE TABLE to.`.inner_id.u2` (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192"), "to"),
					inDatabase(withUUID(cleanupRow("as", "MaterializedView", "CREATE MATERIALIZED VIEW to.as (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192 AS SELECT x FROM to.src"), "u1"), "to"),
					inDatabase(cleanupRow("src", "MergeTree", "CREATE TABLE to.src (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192"), "to"),
					inDatabase(withUUID(cleanupRow("to", "MaterializedView", "CREATE MATERIALIZED VIEW to.to (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192 AS SELECT x FROM to.src"), "u2"), "to"),
				},
			},
		},
	}
	db := openClickHouseSQLMock(t, c, queries, nil)

	objects, err := clickhouse.NewClickHouseWriter(db.SQL, "to").CleanupCatalog().Objects(t.Context(), db.SQL, "to")

	c.Assert(err, qt.IsNil)
	c.Assert(objects, qt.DeepEquals, []dbreset.CleanupObject{
		{
			Kind: "table", Schema: "to", Table: "as", Name: ".inner_id.u1", Implicit: true,
			Statement: "DROP TABLE IF EXISTS `to`.`.inner_id.u1` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0",
		},
		{
			Kind: "table", Schema: "to", Table: "to", Name: ".inner_id.u2", Implicit: true,
			Statement: "DROP TABLE IF EXISTS `to`.`.inner_id.u2` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0",
		},
	})
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

// inDatabase is row in database name.
func inDatabase(row []driver.Value, name string) []driver.Value {
	changed := slices.Clone(row)
	changed[0] = name
	return changed
}

// ordinaryViewRows are the objects of an Ordinary database, as 26.11 and
// 24.10 store them: a materialized view mvo with its storage ".inner.mvo", a
// materialized view mvt whose TO target is the user's table ".inner.mvt", and
// the table src both read.
func ordinaryViewRows() [][]driver.Value {
	return [][]driver.Value{
		inOrdinary(cleanupRow(".inner.mvo", "MergeTree", "CREATE TABLE ptah_test.`.inner.mvo` (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192")),
		inOrdinary(cleanupRow(".inner.mvt", "MergeTree", "CREATE TABLE ptah_test.`.inner.mvt` (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192")),
		inOrdinary(cleanupRow("mvo", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mvo (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192 AS SELECT x FROM ptah_test.src")),
		inOrdinary(cleanupRow("mvt", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mvt TO ptah_test.`.inner.mvt` (`x` UInt64) AS SELECT x FROM ptah_test.src")),
		inOrdinary(cleanupRow("src", "MergeTree", "CREATE TABLE ptah_test.src (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192")),
	}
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
