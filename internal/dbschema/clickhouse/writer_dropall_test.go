package clickhouse_test

import (
	"cmp"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

// cleanupObjectsQuery is the inventory DropAllTables takes, spelled out here
// rather than imported so the test pins the SQL a reader would have to change
// on purpose. The cleanup plan's depths read it too, over a named database.
const cleanupObjectsQuery = `
	SELECT database, name, engine, create_table_query,
	       loading_dependent_database, loading_dependent_table
	FROM system.tables
	WHERE database = if(? = '', currentDatabase(), ?)
	  AND is_temporary = 0
	ORDER BY name
`

// viewStorageQueries are the read that says which table holds the rows of
// each materialized view, under the setting that writes the storage's UUID
// into the view's stored statement, by whether it names its database or reads
// the connection's current one. The reader, the cleanup and the reset listing
// all take it.
var viewStorageQueries = map[bool]string{
	true: `
	SELECT name, toString(uuid), engine, create_table_query
	FROM system.tables
	WHERE database = ?
	ORDER BY name
	SETTINGS show_table_uuid_in_table_create_query_if_not_nil = 1`,
	false: `
	SELECT name, toString(uuid), engine, create_table_query
	FROM system.tables
	WHERE database = currentDatabase()
	ORDER BY name
	SETTINGS show_table_uuid_in_table_create_query_if_not_nil = 1`,
}

// storageSettingsClause ends each of viewStorageQueries; a session that
// refuses the setting is read again without it.
const storageSettingsClause = "\n\tSETTINGS show_table_uuid_in_table_create_query_if_not_nil = 1"

// cleanupObjectsColumns are the columns of cleanupObjectsQuery.
var cleanupObjectsColumns = []string{
	"database", "name", "engine", "create_table_query", "loading_dependent_database", "loading_dependent_table",
}

// catalogRow is one object of a database as the catalog lists it to a
// cleanup: its row of cleanupObjectsQuery and its row of viewStorageQueries.
type catalogRow struct {
	database, name, engine, createSQL string
	// uuid is the object's UUID, and stored the statement viewStorageQueries
	// reads for it, createSQL where empty.
	uuid, stored string
	dependents   []string
}

// cleanupRow is an object of database ptah_test with the UUID of zeros
// ([withUUID] gives it one), which the objects named by dependents in the same
// database need to load.
func cleanupRow(name, engine, createSQL string, dependents ...string) catalogRow {
	return catalogRow{
		database: "ptah_test", name: name, engine: engine, createSQL: createSQL,
		uuid: "00000000-0000-0000-0000-000000000000", dependents: dependents,
	}
}

// withUUID is row with the object's UUID.
func withUUID(row catalogRow, uuid string) catalogRow {
	row.uuid = uuid
	return row
}

// storedAs is row whose statement, read under the setting of
// viewStorageQueries, is statement: a view that owns storage in an Atomic
// database names the storage's UUID there.
func storedAs(row catalogRow, statement string) catalogRow {
	row.stored = statement
	return row
}

// inDatabase is row in database name.
func inDatabase(row catalogRow, name string) catalogRow {
	row.database = name
	return row
}

// inventoryRow is row as cleanupObjectsQuery lists it.
func (row catalogRow) inventoryRow() []driver.Value {
	databases := make([]string, 0, len(row.dependents))
	for range row.dependents {
		databases = append(databases, row.database)
	}
	return []driver.Value{row.database, row.name, row.engine, row.createSQL, databases, append(make([]string, 0), row.dependents...)}
}

// storageRow is row as viewStorageQueries lists it.
func (row catalogRow) storageRow() []driver.Value {
	return []driver.Value{row.name, row.uuid, row.engine, cmp.Or(row.stored, row.createSQL)}
}

// storageQuery is viewStorageQueries over database, the connection's current
// one where empty, answering rows.
func storageQuery(database string, rows ...catalogRow) sqlMockQuery {
	listed := make([][]driver.Value, 0, len(rows))
	for _, row := range rows {
		listed = append(listed, row.storageRow())
	}
	var args []driver.NamedValue
	if database != "" {
		args = []driver.NamedValue{{Ordinal: 1, Value: database}}
	}
	return sqlMockQuery{
		sql:    viewStorageQueries[database != ""],
		args:   args,
		result: dbtest.QueryResult{Columns: []string{"name", "uuid", "engine", "statement"}, Rows: listed},
	}
}

// cleanupQueries are the reads of the cleanup's inventory of database
// ([readCleanupObjects]): which table holds each view's rows, then every
// object, both answering rows. An empty database is the connection's current
// one.
func cleanupQueries(database string, rows ...catalogRow) []sqlMockQuery {
	listed := make([][]driver.Value, 0, len(rows))
	for _, row := range rows {
		listed = append(listed, row.inventoryRow())
	}
	return []sqlMockQuery{
		storageQuery(database, rows...),
		{
			sql:    cleanupObjectsQuery,
			args:   []driver.NamedValue{{Ordinal: 1, Value: database}, {Ordinal: 2, Value: database}},
			result: dbtest.QueryResult{Columns: cleanupObjectsColumns, Rows: listed},
		},
	}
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
	queries := cleanupQueries("",
		withUUID(cleanupRow(".inner_id.1", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.1` (id UInt64) ENGINE = MergeTree ORDER BY id"), "s1"),
		cleanupRow("buffered", "Buffer", "CREATE TABLE ptah_test.buffered (id UInt64) ENGINE = Buffer(ptah_test, source, 1, 1, 1, 1, 1, 1, 1)"),
		cleanupRow("enriched", "MergeTree", "CREATE TABLE ptah_test.enriched (id UInt64, v String DEFAULT dictGet('ptah_test.lookup', 'v', id)) ENGINE = MergeTree ORDER BY id"),
		cleanupRow("live", "LiveView", "CREATE LIVE VIEW ptah_test.live AS SELECT count() FROM ptah_test.source"),
		cleanupRow("lookup", "Dictionary", "CREATE DICTIONARY ptah_test.lookup (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'source')) LIFETIME(0) LAYOUT(FLAT())", "enriched", "lookup_table"),
		cleanupRow("lookup_table", "Dictionary", "CREATE TABLE ptah_test.lookup_table (id UInt64, v String) ENGINE = Dictionary(ptah_test.lookup)"),
		cleanupRow("merged", "Merge", "CREATE TABLE ptah_test.merged (id UInt64) ENGINE = Merge(ptah_test, '^source$')"),
		storedAs(withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mv (id UInt64) ENGINE = MergeTree ORDER BY id AS SELECT id FROM ptah_test.source"), "1"),
			"CREATE MATERIALIZED VIEW ptah_test.mv UUID '1' TO INNER UUID 's1' (id UInt64) ENGINE = MergeTree ORDER BY id AS SELECT id FROM ptah_test.source"),
		cleanupRow("nothing", "Null", "CREATE TABLE ptah_test.nothing (id UInt64) ENGINE = Null"),
		cleanupRow("source", "MergeTree", "CREATE TABLE ptah_test.source (id UInt64, v String) ENGINE = MergeTree ORDER BY id", "lookup"),
		cleanupRow("v", "View", "CREATE VIEW ptah_test.v AS SELECT id FROM ptah_test.merged"),
	)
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
	queries := cleanupQueries("",
		cleanupRow("a_source", "MergeTree", "CREATE TABLE ptah_test.a_source (id UInt64) ENGINE = MergeTree ORDER BY id"),
		cleanupRow("z_table", "MergeTree", "CREATE TABLE ptah_test.z_table (id UInt64) ENGINE = MergeTree ORDER BY id"),
	)
	queries[1].result.Rows[0][4], queries[1].result.Rows[0][5] = []string{"other"}, []string{"z_table"}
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
// drops before the views as a materialized view's storage. In a database that
// gives every object the UUID of zeros, Ordinary or Memory, the storage of mvo
// is ".inner.mvo", which 24.10 and 26.11 drop under the server's limit when
// DROP VIEW drops it; ".inner.mvt", the TO target of mvt, is the user's table
// and goes after the views. In an Atomic database the storage is the table
// whose UUID the view's statement names, renamed or not, and a table the user
// named ".inner_id.<the view's UUID>" goes after the views, as the TO target of
// a view or as a table that took the name of a renamed storage. A table under
// the former name of a storage moved to another database goes before the
// views, because 24.10 drops it with DROP VIEW under the server's limit. So
// does the table a failed refresh of a refreshable view leaves,
// ".tmp.inner_id.<the view's UUID>".
func TestWriterDropAllTables_DropsAViewStorageFirst(t *testing.T) {
	const tail = " SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"
	tests := []struct {
		name string
		rows []catalogRow
		want []string
	}{
		{
			name: "a database that gives every object the UUID of zeros",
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
			rows: []catalogRow{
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
		{
			name: "a renamed storage and a table under its former name in an Atomic database",
			rows: renamedStorageRows(),
			want: []string{
				"DROP TABLE IF EXISTS `ptah_test`.`renamed`" + tail,
				"DROP VIEW IF EXISTS `ptah_test`.`mv`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`.inner_id.u1`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`src`" + tail,
			},
		},
		{
			name: "a renamed storage of view as.as, which 24.10 stores with its names unquoted",
			rows: []catalogRow{
				inDatabase(withUUID(cleanupRow(".inner_id.u1", "MergeTree", "CREATE TABLE as.`.inner_id.u1` (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u9"), "as"),
				inDatabase(storedAs(withUUID(cleanupRow("as", "MaterializedView", "CREATE MATERIALIZED VIEW as.as (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM as.src"), "u1"),
					"CREATE MATERIALIZED VIEW as.as UUID 'u1' TO INNER UUID 's1' (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM as.src"), "as"),
				inDatabase(withUUID(cleanupRow("renamed", "MergeTree", "CREATE TABLE as.renamed (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "s1"), "as"),
				inDatabase(withUUID(cleanupRow("src", "MergeTree", "CREATE TABLE as.src (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u4"), "as"),
			},
			want: []string{
				"DROP TABLE IF EXISTS `as`.`renamed`" + tail,
				"DROP VIEW IF EXISTS `as`.`as`" + tail,
				"DROP TABLE IF EXISTS `as`.`.inner_id.u1`" + tail,
				"DROP TABLE IF EXISTS `as`.`src`" + tail,
			},
		},
		{
			name: "a refreshable view whose failed refresh left its tmp table",
			rows: []catalogRow{
				withUUID(cleanupRow(".inner_id.u7", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u7` (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "s7"),
				withUUID(cleanupRow(".tmp.inner_id.u7", "MergeTree", "CREATE TABLE ptah_test.`.tmp.inner_id.u7` (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "t7"),
				withUUID(cleanupRow("_tmp_replace_1", "MergeTree", "CREATE TABLE ptah_test._tmp_replace_1 (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "t8"),
				storedAs(withUUID(cleanupRow("mvr", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mvr REFRESH EVERY 1 HOUR (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM ptah_test.src"), "u7"),
					"CREATE MATERIALIZED VIEW ptah_test.mvr UUID 'u7' REFRESH EVERY 1 HOUR (`x` UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 8192 AS SELECT x FROM ptah_test.src"),
				withUUID(cleanupRow("src", "MergeTree", "CREATE TABLE ptah_test.src (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u4"),
			},
			want: []string{
				"DROP TABLE IF EXISTS `ptah_test`.`.inner_id.u7`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`.tmp.inner_id.u7`" + tail,
				"DROP VIEW IF EXISTS `ptah_test`.`mvr`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`_tmp_replace_1`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`src`" + tail,
			},
		},
		{
			name: "a storage moved to another database and a table under its former name",
			rows: movedStorageRows(),
			want: []string{
				"DROP TABLE IF EXISTS `ptah_test`.`.inner_id.u1`" + tail,
				"DROP VIEW IF EXISTS `ptah_test`.`mv`" + tail,
				"DROP TABLE IF EXISTS `ptah_test`.`src`" + tail,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			queries := cleanupQueries("", test.rows...)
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
	queries := cleanupQueries("",
		cleanupRow(`a\b`, "MergeTree", "CREATE TABLE ptah_test.`a\\\\b` (id UInt64) ENGINE = MergeTree ORDER BY id"),
		cleanupRow("us`ers", "Memory", "CREATE TABLE ptah_test.`us``ers` (id UInt64) ENGINE = Memory"),
		cleanupRow("v`_users", "View", "CREATE VIEW ptah_test.`v``_users` AS SELECT 1"),
	)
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

// TestWriterDropAllTables_FailurePath pins that a read of the catalog the
// server refuses stops the reset before any drop.
func TestWriterDropAllTables_FailurePath(t *testing.T) {
	refused := errors.New("code 497: not enough privileges")
	storageRefused := storageQuery("")
	storageRefused.err = refused
	inventoryRefused := cleanupQueries("")
	inventoryRefused[1].err = refused
	tests := []struct {
		name    string
		queries []sqlMockQuery
		wantErr string
	}{
		{
			name:    "the read of the views' storage",
			queries: []sqlMockQuery{storageRefused},
			wantErr: `clickhouse: read the storage of materialized views: code 497: not enough privileges`,
		},
		{
			name:    "the inventory",
			queries: inventoryRefused,
			wantErr: `clickhouse: list objects to drop: code 497: not enough privileges`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openClickHouseSQLMock(t, c, test.queries, nil)

			err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").DropAllTables(t.Context())

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			assertClickHouseSQLMockComplete(c, db, test.queries, nil)
		})
	}
}

// settingRefusedQueries are the reads of the views' storage on a session that
// refuses the setting the first read sets, as readonly = 1 refuses every
// setting with code 164: the read with the setting, refused, then the read
// without it, which lists rows.
func settingRefusedQueries(rows ...catalogRow) []sqlMockQuery {
	return refusedSettingQueries(&clickhousedriver.Exception{
		Code: 164, Message: "Cannot modify 'show_table_uuid_in_table_create_query_if_not_nil' setting in readonly mode",
	}, rows...)
}

// refusedSettingQueries are [settingRefusedQueries] on a session whose server
// refuses the setting with refusal.
func refusedSettingQueries(refusal error, rows ...catalogRow) []sqlMockQuery {
	refused := storageQuery("")
	refused.err = refusal
	unset := storageQuery("", rows...)
	unset.sql = strings.TrimSuffix(unset.sql, storageSettingsClause)
	return []sqlMockQuery{refused, unset}
}

// TestWriterDropAllTables_NamesAZeroUUIDStorageOnASessionThatMayNotSetTheRead
// pins the storage of a view in a database that gives every object the UUID
// of zeros, on a session that refuses the setting the read of the views'
// storage sets: the server finds that storage by its name, ".inner.<the
// view's name>", so the read goes without the setting and the reset drops the
// storage first. Without the second read the reset fails before it drops
// anything.
func TestWriterDropAllTables_NamesAZeroUUIDStorageOnASessionThatMayNotSetTheRead(t *testing.T) {
	const tail = " SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"
	c := qt.New(t)
	rows := ordinaryViewRows()
	queries := append(settingRefusedQueries(rows...), cleanupQueries("", rows...)[1])
	execs := []sqlMockExec{
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`.inner.mvo`" + tail},
		{sql: "DROP VIEW IF EXISTS `ptah_test`.`mvo`" + tail},
		{sql: "DROP VIEW IF EXISTS `ptah_test`.`mvt`" + tail},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`.inner.mvt`" + tail},
		{sql: "DROP TABLE IF EXISTS `ptah_test`.`src`" + tail},
	}
	db := openClickHouseSQLMock(t, c, queries, execs)

	err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").DropAllTables(t.Context())

	c.Assert(err, qt.IsNil)
	assertClickHouseSQLMockComplete(c, db, queries, execs)
}

// TestWriterDropAllTables_RefusesAStorageItCannotAskTheServerFor pins the
// refusal on a session that refuses the setting the read of the views'
// storage sets, where a view has a UUID: the table under the name the server
// gave its storage may be a user's table that took the name after the storage
// was renamed away, and only the setting tells them apart. The reset refuses
// before it drops anything. Without the refusal it drops that table as the
// view's storage.
func TestWriterDropAllTables_RefusesAStorageItCannotAskTheServerFor(t *testing.T) {
	tests := []struct {
		name    string
		refusal *clickhousedriver.Exception
	}{
		{
			name:    "readonly = 1",
			refusal: &clickhousedriver.Exception{Code: 164, Message: "Cannot modify 'show_table_uuid_in_table_create_query_if_not_nil' setting in readonly mode"},
		},
		{
			name:    "a CONST constraint of the settings profile",
			refusal: &clickhousedriver.Exception{Code: 452, Message: "Setting show_table_uuid_in_table_create_query_if_not_nil should not be changed"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			queries := refusedSettingQueries(test.refusal,
				withUUID(cleanupRow(".inner_id.u1", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u1` (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "s1"),
				withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mv (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM ptah_test.src"), "u1"),
			)
			db := openClickHouseSQLMock(t, c, queries, nil)

			err := clickhouse.NewClickHouseWriter(db.SQL, "ptah_test").DropAllTables(t.Context())

			c.Assert(err, qt.ErrorMatches, fmt.Sprintf(`clickhouse: cannot tell which table holds the rows of materialized view "mv": `+
				`the session refused show_table_uuid_in_table_create_query_if_not_nil, `+
				`and a table under the name of the view's storage may be another table: code: %d, message: .*`, test.refusal.Code))
			var exception *clickhousedriver.Exception
			c.Assert(err, qt.ErrorAs, &exception)
			c.Assert(exception.Code, qt.Equals, test.refusal.Code)
			assertClickHouseSQLMockComplete(c, db, queries, nil)
		})
	}
}

// movedStorageRows are the objects of an Atomic database whose view mv keeps
// its rows in a table of another database, its storage moved there with
// RENAME TABLE: the view's statement names the UUID s1, which no object of
// the database has, and the user's table that took the storage's former name
// ".inner_id.u1" carries a UUID of its own.
func movedStorageRows() []catalogRow {
	return []catalogRow{
		withUUID(cleanupRow(".inner_id.u1", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u1` (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u9"),
		storedAs(withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mv (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM ptah_test.src"), "u1"),
			"CREATE MATERIALIZED VIEW ptah_test.mv UUID 'u1' TO INNER UUID 's1' (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM ptah_test.src"),
		withUUID(cleanupRow("src", "MergeTree", "CREATE TABLE ptah_test.src (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u4"),
	}
}

// renamedStorageRows are the objects of an Atomic database whose view mv
// keeps its rows in renamed, the table its storage was renamed to, as 24.10
// and 26.11 store them under the setting of viewStorageQueries: the view's
// statement names the UUID s1 of renamed, and the user's table that took the
// storage's former name ".inner_id.u1" carries a UUID of its own.
func renamedStorageRows() []catalogRow {
	return []catalogRow{
		withUUID(cleanupRow(".inner_id.u1", "MergeTree", "CREATE TABLE ptah_test.`.inner_id.u1` (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u9"),
		storedAs(withUUID(cleanupRow("mv", "MaterializedView", "CREATE MATERIALIZED VIEW ptah_test.mv (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM ptah_test.src"), "u1"),
			"CREATE MATERIALIZED VIEW ptah_test.mv UUID 'u1' TO INNER UUID 's1' (`x` UInt64) ENGINE = MergeTree ORDER BY x AS SELECT x FROM ptah_test.src"),
		withUUID(cleanupRow("renamed", "MergeTree", "CREATE TABLE ptah_test.renamed (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "s1"),
		withUUID(cleanupRow("src", "MergeTree", "CREATE TABLE ptah_test.src (`x` UInt64) ENGINE = MergeTree ORDER BY x"), "u4"),
	}
}
