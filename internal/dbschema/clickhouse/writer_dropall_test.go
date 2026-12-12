package clickhouse_test

import (
	"database/sql/driver"
	"errors"
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// cleanupObjectsQuery is the one inventory DropAllTables takes, spelled out
// here rather than imported so the test pins the SQL a reader would have to
// change on purpose. The cleanup plan's depths read it too, over a named
// database.
const cleanupObjectsQuery = `
	SELECT t.database, t.name, t.engine, t.create_table_query,
	       t.loading_dependent_database, t.loading_dependent_table, toString(t.uuid), d.engine
	FROM system.tables AS t
	INNER JOIN system.databases AS d ON d.name = t.database
	WHERE t.database = if(? = '', currentDatabase(), ?)
	  AND t.is_temporary = 0
	ORDER BY t.name
`

// currentDatabaseArgs are the arguments DropAllTables reads
// cleanupObjectsQuery with: the connection's current database.
var currentDatabaseArgs = []driver.NamedValue{{Ordinal: 1, Value: ""}, {Ordinal: 2, Value: ""}}

// cleanupObjectsColumns are the columns of cleanupObjectsQuery.
var cleanupObjectsColumns = []string{
	"database", "name", "engine", "create_table_query", "loading_dependent_database", "loading_dependent_table", "uuid",
	"database_engine",
}

// cleanupRow is one row of cleanupObjectsQuery in database ptah_test, an
// Atomic database, with the UUID of zeros ([withUUID] gives it one).
func cleanupRow(name, engine, createSQL string, dependents ...string) []driver.Value {
	databases := make([]string, 0, len(dependents))
	for range dependents {
		databases = append(databases, "ptah_test")
	}
	return []driver.Value{
		"ptah_test", name, engine, createSQL, databases, append(make([]string, 0), dependents...),
		"00000000-0000-0000-0000-000000000000", "Atomic",
	}
}

// withUUID is row with the object's UUID.
func withUUID(row []driver.Value, uuid string) []driver.Value {
	changed := slices.Clone(row)
	changed[6] = uuid
	return changed
}

// inOrdinary is row in an Ordinary database, which gives every object the
// UUID of zeros.
func inOrdinary(row []driver.Value) []driver.Value {
	changed := slices.Clone(row)
	changed[7] = "Ordinary"
	return changed
}

// TestWriterDropAllTables_DropsEveryObjectInDependencyOrder pins what a
// ClickHouse reset destroys and in which order: every object of the database,
// whatever its engine, views first, a dictionary with DROP DICTIONARY, and each
// object after the objects that need it to load.
//
// Every caller of DropAllTables replays DDL into the database afterwards, so an
// object left standing makes the next CREATE fail with "already exists". The
// rows are the engines 26.11 and 24.10 keep beside the MergeTree family. The
// dependencies are the three the servers refuse a drop for: the table a
// dictionary reads (source), the dictionary a Dictionary-engine table reads
// (lookup_table), and the dictionary a DEFAULT calls with dictGet (enriched).
// A materialized view's storage table is dropped before every view.
func TestWriterDropAllTables_DropsEveryObjectInDependencyOrder(t *testing.T) {
	c := qt.New(t)
	queries := []sqlMockQuery{{
		sql:  cleanupObjectsQuery,
		args: currentDatabaseArgs,
		result: dbtest.QueryResult{
			Columns: cleanupObjectsColumns,
			Rows: [][]driver.Value{
				cleanupRow(".inner_id.1", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.1` (id UInt64) ENGINE = MergeTree ORDER BY id"),
				cleanupRow("buffered", "Buffer", "CREATE TABLE ptah_test.buffered (id UInt64) ENGINE = Buffer(ptah_test, source, 1, 1, 1, 1, 1, 1, 1)"),
				cleanupRow("enriched", "MergeTree", "CREATE TABLE ptah_test.enriched (id UInt64, v String DEFAULT dictGet('ptah_test.lookup', 'v', id)) ENGINE = MergeTree ORDER BY id"),
				cleanupRow("live", "LiveView", "CREATE LIVE VIEW ptah_test.live AS SELECT count() FROM ptah_test.source"),
				cleanupRow("lookup", "Dictionary", "CREATE DICTIONARY ptah_test.lookup (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'source')) LIFETIME(0) LAYOUT(FLAT())", "enriched", "lookup_table"),
				cleanupRow("lookup_table", "Dictionary", "CREATE TABLE ptah_test.lookup_table (id UInt64, v String) ENGINE = Dictionary(ptah_test.lookup)"),
				cleanupRow("merged", "Merge", "CREATE TABLE ptah_test.merged (id UInt64) ENGINE = Merge(ptah_test, '^source$')"),
				withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mv (id UInt64) ENGINE = MergeTree ORDER BY id AS SELECT id FROM ptah_test.source"), "1"),
				cleanupRow("nothing", "Null", "CREATE TABLE ptah_test.nothing (id UInt64) ENGINE = Null"),
				cleanupRow("source", "MergeTree", "CREATE TABLE ptah_test.source (id UInt64, v String) ENGINE = MergeTree ORDER BY id", "lookup"),
				cleanupRow("v", "View", "CREATE VIEW ptah_test.v AS SELECT id FROM ptah_test.merged"),
			},
		},
	}}
	execs := []sqlMockExec{
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`.inner_id.1` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP VIEW IF EXISTS `ptah_test`.`live` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP VIEW IF EXISTS `ptah_test`.`mv` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP VIEW IF EXISTS `ptah_test`.`v` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`lookup_table` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`buffered` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`enriched` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP DICTIONARY IF EXISTS `ptah_test`.`lookup` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`merged` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`nothing` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`source` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
	}
	db := openClickHouseSQLMock(t, c, queries, execs)

	err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").DropAllTables(t.Context())

	c.Assert(err, qt.IsNil)
	assertClickHouseSQLMockComplete(c, db, queries, execs)
}

// TestWriterDropAllTables_IgnoresADependentInAnotherDatabase pins that only a
// dependent of the same database orders the drops: a dependent elsewhere is
// not dropped by this reset, so waiting for it would hold the object back
// forever, and the server's refusal names it instead.
func TestWriterDropAllTables_IgnoresADependentInAnotherDatabase(t *testing.T) {
	c := qt.New(t)
	queries := []sqlMockQuery{{
		sql:  cleanupObjectsQuery,
		args: currentDatabaseArgs,
		result: dbtest.QueryResult{
			Columns: cleanupObjectsColumns,
			Rows: [][]driver.Value{
				{"ptah_test", "a_source", "MergeTree", "CREATE TABLE ptah_test.a_source (id UInt64) ENGINE = MergeTree ORDER BY id",
					[]string{"other"}, []string{"z_table"}, "00000000-0000-0000-0000-000000000000", "Atomic"},
				cleanupRow("z_table", "MergeTree", "CREATE TABLE ptah_test.z_table (id UInt64) ENGINE = MergeTree ORDER BY id"),
			},
		},
	}}
	execs := []sqlMockExec{
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`a_source` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`z_table` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
	}
	db := openClickHouseSQLMock(t, c, queries, execs)

	err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").DropAllTables(t.Context())

	c.Assert(err, qt.IsNil)
	assertClickHouseSQLMockComplete(c, db, queries, execs)
}

// TestWriterDropAllTables_DropsAViewStorageFirst pins which table the reset
// drops before the views as a materialized view's storage. In an Ordinary
// database the storage of mvo is ".inner.mvo", which 24.10 and 26.11 drop
// under the server's limit when DROP VIEW drops it; ".inner.mvt", the TO
// target of mvt, is the user's table and goes after the views. In an Atomic
// database the TO target the user named ".inner_id.<the view's UUID>" goes
// after the views too.
func TestWriterDropAllTables_DropsAViewStorageFirst(t *testing.T) {
	const tail = " SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"
	tests := []struct {
		name string
		rows [][]driver.Value
		want []string
	}{
		{
			name: "an Ordinary database",
			rows: ordinaryViewRows(),
			want: []string{
				"DROP TABLE IF EXISTS `ptah_test`.`.inner.mvo`" + tail,
				"DROP VIEW IF EXISTS `ptah_test`.`mvo`" + tail,
				"DROP VIEW IF EXISTS `ptah_test`.`mvt`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`.inner.mvt`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`src`" + tail,
			},
		},
		{
			name: "a TO target named after the view's UUID in an Atomic database",
			rows: [][]driver.Value{
				cleanupRow(".inner_id.u3", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u3` (`x` UInt64) ENGINE = MergeTree ORDER BY x"),
				withUUID(cleanupRow("mvc", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mvc TO ptah_test.`.inner_id.u3` (`x` UInt64) AS SELECT x FROM ptah_test.src"), "u3"),
				withUUID(cleanupRow("src", "MergeTree", "CREATE TABLE ptah_test.src (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u4"),
			},
			want: []string{
				"DROP VIEW IF EXISTS `ptah_test`.`mvc`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`.inner_id.u3`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`src`" + tail,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			queries := []sqlMockQuery{{
				sql:    cleanupObjectsQuery,
				args:   currentDatabaseArgs,
				result: dbtest.QueryResult{Columns: cleanupObjectsColumns, Rows: test.rows},
			}}
			execs := make([]sqlMockExec, 0, len(test.want))
			for _, statement := range test.want {
				execs = append(execs, sqlMockExec{sql: statement})
			}
			db := openClickHouseSQLMock(t, c, queries, execs)

			err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").DropAllTables(t.Context())

			c.Assert(err, qt.IsNil)
			assertClickHouseSQLMockComplete(c, db, queries, execs)
		})
	}
}

// TestWriterDropAllTables_QuotesEveryName pins the cleanup of objects whose
// names hold a backtick or a backslash. ClickHouse holds such tables, and the
// cleanup quotes each name the way the renderer created it, so the database is
// emptied rather than refused. Written without the backslash doubled, `a\b`
// names a table that does not exist and IF EXISTS hides it.
func TestWriterDropAllTables_QuotesEveryName(t *testing.T) {
	c := qt.New(t)
	queries := []sqlMockQuery{{
		sql:  cleanupObjectsQuery,
		args: currentDatabaseArgs,
		result: dbtest.QueryResult{
			Columns: cleanupObjectsColumns,
			Rows: [][]driver.Value{
				cleanupRow(`a\b`, "MergeTree", "CREATE TABLE ptah_test.`a\\\\b` (id UInt64) ENGINE = MergeTree ORDER BY id"),
				cleanupRow("us`ers", "Memory", "CREATE TABLE ptah_test.`us``ers` (id UInt64) ENGINE = Memory"),
				cleanupRow("v`_users", "View", "CREATE VIEW ptah_test.`v``_users` AS SELECT 1"),
			},
		},
	}}
	execs := []sqlMockExec{
		{sql: "DROP VIEW IF EXISTS `ptah_test`.`v``_users` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`a\\\\b` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`us``ers` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
	}
	db := openClickHouseSQLMock(t, c, queries, execs)

	err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").DropAllTables(t.Context())

	c.Assert(err, qt.IsNil)
	assertClickHouseSQLMockComplete(c, db, queries, execs)
}

// TestWriterDropAllTables_FailurePath pins that a listing the server refuses
// stops the reset before any drop.
func TestWriterDropAllTables_FailurePath(t *testing.T) {
	c := qt.New(t)
	queries := []sqlMockQuery{{sql: cleanupObjectsQuery, args: currentDatabaseArgs, err: errors.New("code 497: not enough privileges")}}
	db := openClickHouseSQLMock(t, c, queries, nil)

	err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").DropAllTables(t.Context())

	c.Assert(err, qt.ErrorMatches, `clickhouse: list objects to drop: code 497: not enough privileges`)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}
