package clickhouse_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform/capability"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbschema/dbtest"
)

const databaseRealmObjectsQuery = `
	SELECT name, engine, create_table_query
	FROM system.tables
	WHERE database = ?
	  AND is_temporary = 0
	ORDER BY name
`

const databaseRealmEngineQuery = `
	SELECT engine
	FROM system.databases
	WHERE name = ?
`

const databaseRealmVersionQuery = `SELECT version()`

const databaseRealmTemporaryObjectsQuery = `
	SELECT name
	FROM system.tables
	WHERE is_temporary = 1
	ORDER BY name
`

const databaseRealmGlobalPrivilegesQuery = `
	CHECK GRANT SHOW DATABASES, SHOW TABLES ON *.*
`

const databaseRealmExternalDependenciesQuery = `
	SELECT database, name, engine
	FROM system.tables
	WHERE database != ?
	  AND database NOT IN (
	    'INFORMATION_SCHEMA',
	    '_temporary_and_external_tables',
	    'information_schema',
	    'system'
	  )
	  AND engine IN (
	    'Buffer',
	    'Dictionary',
	    'Distributed',
	    'LiveView',
	    'MaterializedView',
	    'Merge',
	    'View',
	    'WindowView'
	  )
	ORDER BY database, name
	LIMIT 1
`

type sqlMockQuery struct {
	sql    string
	args   []driver.NamedValue
	result dbtest.QueryResult
	err    error
}

type sqlMockExec struct {
	sql  string
	args []driver.NamedValue
	err  error
}

// TestWriterDropDatabaseRealm_DropsPersistentObjectsInDependencyOrder pins
// that the realm cleanup drops in the reset's order, from the reset's
// inventory ([clickhouse.Writer.DropAllTables]): a materialized view's storage
// table first, then the views, a Dictionary-engine table, the dictionary it
// reads and every other table, each name qualified with the database.
func TestWriterDropDatabaseRealm_DropsPersistentObjectsInDependencyOrder(t *testing.T) {
	c := qt.New(t)
	database := "analytics`realm"
	privilegesQuery := "CHECK GRANT SHOW DATABASES, SHOW TABLES, DROP TABLE, DROP VIEW, " +
		"DROP DICTIONARY ON `analytics``realm`.*"
	queryArgs := []driver.NamedValue{{Ordinal: 1, Value: database}}
	objects := [][]string{
		{".inner_id.u1", "MergeTree", "CREATE TABLE `analytics``realm`.`.inner_id.u1` (id UInt64) ENGINE = MergeTree ORDER BY id"},
		{"dictionary_table", "Dictionary", "CREATE TABLE `analytics``realm`.dictionary_table (id UInt64) ENGINE = Dictionary(lookup)"},
		{"events`daily", "MergeTree", "CREATE OR REPLACE TABLE `analytics``realm`.`events``daily` (id UInt64) ENGINE = MergeTree ORDER BY id"},
		{"events_mv", "MaterializedView", "CREATE OR REPLACE MATERIALIZED VIEW `analytics``realm`.events_mv ENGINE = MergeTree ORDER BY id AS SELECT 1 AS id"},
		{"events_view", "View", "CREATE OR REPLACE VIEW `analytics``realm`.events_view AS SELECT 1"},
		{"legacy_live", "LiveView", "CREATE LIVE VIEW `analytics``realm`.legacy_live AS SELECT 1"},
		{"lookup", "Dictionary", "CREATE OR REPLACE DICTIONARY `analytics``realm`.lookup (id UInt64) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT())"},
		{"queue", "Kafka", "CREATE TABLE `analytics``realm`.queue (payload String) ENGINE = Kafka"},
		{"windowed", "WindowView", "CREATE WINDOW VIEW `analytics``realm`.windowed AS SELECT 1"},
	}
	listed := make([][]driver.Value, 0, len(objects))
	for _, object := range objects {
		listed = append(listed, []driver.Value{object[0], object[1], object[2]})
	}
	queries := append(
		databaseRealmPreflightQueries(database, privilegesQuery, "Atomic"),
		sqlMockQuery{
			sql:    databaseRealmObjectsQuery,
			args:   queryArgs,
			result: dbtest.QueryResult{Columns: []string{"name", "engine", "create_table_query"}, Rows: listed},
		},
		databaseRealmInventoryQuery(database,
			realmInventoryRow(database, objects[0][0], objects[0][1], objects[0][2], "i1"),
			realmInventoryRow(database, objects[1][0], objects[1][1], objects[1][2], "i2"),
			realmInventoryRow(database, objects[2][0], objects[2][1], objects[2][2], "i3"),
			realmInventoryRow(database, objects[3][0], objects[3][1], objects[3][2], "u1"),
			realmInventoryRow(database, objects[4][0], objects[4][1], objects[4][2], "i5"),
			realmInventoryRow(database, objects[5][0], objects[5][1], objects[5][2], "i6"),
			realmInventoryRow(database, objects[6][0], objects[6][1], objects[6][2], "i7", "dictionary_table"),
			realmInventoryRow(database, objects[7][0], objects[7][1], objects[7][2], "i8"),
			realmInventoryRow(database, objects[8][0], objects[8][1], objects[8][2], "i9"),
		),
		databaseRealmGrantedQuery(privilegesQuery),
		databaseRealmGlobalGrantedQuery(),
		databaseRealmNoExternalDependencyQuery(database),
		sqlMockQuery{
			sql:    databaseRealmObjectsQuery,
			args:   queryArgs,
			result: dbtest.QueryResult{Columns: []string{"name", "engine", "create_table_query"}},
		},
	)
	execs := []sqlMockExec{
		{sql: "DROP TABLE IF EXISTS `analytics``realm`.`.inner_id.u1` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP VIEW IF EXISTS `analytics``realm`.`events_mv` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP VIEW IF EXISTS `analytics``realm`.`events_view` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP VIEW IF EXISTS `analytics``realm`.`legacy_live` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP VIEW IF EXISTS `analytics``realm`.`windowed` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `analytics``realm`.`dictionary_table` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP DICTIONARY IF EXISTS `analytics``realm`.`lookup` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `analytics``realm`.`events``daily` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
		{sql: "DROP TABLE IF EXISTS `analytics``realm`.`queue` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
	}
	db := openClickHouseSQLMock(t, c, queries, execs)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(err, qt.IsNil)
	assertClickHouseSQLMockComplete(c, db, queries, execs)
}

func TestWriterDropDatabaseRealm_UnknownObjectFailsBeforeMutation(t *testing.T) {
	c := qt.New(t)
	database := "analytics"
	privilegesQuery := databaseRealmPrivilegesQuery(database)
	queries := append(
		databaseRealmPreflightQueries(database, privilegesQuery, "Atomic"),
		sqlMockQuery{
			sql:  databaseRealmObjectsQuery,
			args: []driver.NamedValue{{Ordinal: 1, Value: database}},
			result: dbtest.QueryResult{
				Columns: []string{"name", "engine", "create_table_query"},
				Rows: [][]driver.Value{
					{"events", "MergeTree", "CREATE TABLE analytics.events (id UInt64) ENGINE = MergeTree ORDER BY id"},
					{"future_view", "FutureView", "CREATE FUTURE VIEW analytics.future_view AS SELECT 1"},
				},
			},
		},
	)
	db := openClickHouseSQLMock(t, c, queries, nil)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(err, qt.ErrorMatches, `clickhouse: refusing to clean database "analytics": .*`)
	c.Assert(err.Error(), qt.Contains, `persistent object "future_view" with engine "FutureView"`)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

func TestWriterDropDatabaseRealm_VerifiesPersistentObjectsAreGone(t *testing.T) {
	c := qt.New(t)
	database := "analytics"
	privilegesQuery := databaseRealmPrivilegesQuery(database)
	queryArgs := []driver.NamedValue{{Ordinal: 1, Value: database}}
	objectRows := dbtest.QueryResult{
		Columns: []string{"name", "engine", "create_table_query"},
		Rows: [][]driver.Value{
			{"events", "MergeTree", "CREATE TABLE analytics.events (id UInt64) ENGINE = MergeTree ORDER BY id"},
		},
	}
	queries := append(
		databaseRealmPreflightQueries(database, privilegesQuery, "Atomic"),
		sqlMockQuery{sql: databaseRealmObjectsQuery, args: queryArgs, result: objectRows},
		databaseRealmInventoryQuery(database,
			realmInventoryRow(database, "events", "MergeTree", "CREATE TABLE analytics.events (id UInt64) ENGINE = MergeTree ORDER BY id", "i1"),
		),
		databaseRealmGrantedQuery(privilegesQuery),
		databaseRealmGlobalGrantedQuery(),
		databaseRealmNoExternalDependencyQuery(database),
		sqlMockQuery{sql: databaseRealmObjectsQuery, args: queryArgs, result: objectRows},
	)
	execs := []sqlMockExec{
		{sql: "DROP TABLE IF EXISTS `analytics`.`events` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
	}
	db := openClickHouseSQLMock(t, c, queries, execs)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(
		err,
		qt.ErrorMatches,
		`clickhouse: database-realm cleanup left persistent objects in "analytics": events \(MergeTree\)`,
	)
	assertClickHouseSQLMockComplete(c, db, queries, execs)
}

func TestWriterDropDatabaseRealm_CatalogErrorDoesNotMutate(t *testing.T) {
	c := qt.New(t)
	catalogErr := errors.New("catalog unavailable")
	database := "analytics"
	queries := append(
		databaseRealmPreflightQueries(
			database,
			databaseRealmPrivilegesQuery(database),
			"Atomic",
		),
		sqlMockQuery{
			sql:  databaseRealmObjectsQuery,
			args: []driver.NamedValue{{Ordinal: 1, Value: database}},
			err:  catalogErr,
		},
	)
	db := openClickHouseSQLMock(t, c, queries, nil)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(err, qt.ErrorIs, catalogErr)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

func TestWriterDropDatabaseRealm_MissingPrivilegesFailBeforeCatalogRead(t *testing.T) {
	c := qt.New(t)
	database := "analytics"
	privilegesQuery := databaseRealmPrivilegesQuery(database)
	queries := []sqlMockQuery{
		databaseRealmVersionResult("26.2.0.0"),
		{
			sql: privilegesQuery,
			result: dbtest.QueryResult{
				Columns: []string{"result"},
				Rows:    [][]driver.Value{{int64(0)}},
			},
		},
	}
	db := openClickHouseSQLMock(t, c, queries, nil)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(err, qt.ErrorMatches, `clickhouse: database-realm cleanup requires SHOW DATABASES, .*`)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

func TestWriterDropDatabaseRealm_MissingGlobalVisibilityFailsBeforeCatalogRead(
	t *testing.T,
) {
	c := qt.New(t)
	database := "analytics"
	privilegesQuery := databaseRealmPrivilegesQuery(database)
	queries := []sqlMockQuery{
		databaseRealmVersionResult("26.2.0.0"),
		databaseRealmGrantedQuery(privilegesQuery),
		{
			sql: databaseRealmGlobalPrivilegesQuery,
			result: dbtest.QueryResult{
				Columns: []string{"result"},
				Rows:    [][]driver.Value{{int64(0)}},
			},
		},
	}
	db := openClickHouseSQLMock(t, c, queries, nil)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(
		err,
		qt.ErrorMatches,
		`clickhouse: database-realm cleanup requires SHOW DATABASES and SHOW TABLES on \*\.\* `+
			`to prove that external dependencies are absent`,
	)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

func TestWriterDropDatabaseRealm_UnsupportedDatabaseEngineFailsBeforeMutation(t *testing.T) {
	engines := []string{"DataLakeCatalog", "Replicated", "Shared"}

	for _, engine := range engines {
		t.Run(engine, func(t *testing.T) {
			c := qt.New(t)
			database := "analytics"
			privilegesQuery := databaseRealmPrivilegesQuery(database)
			queries := []sqlMockQuery{
				databaseRealmVersionResult("26.2.0.0"),
				databaseRealmGrantedQuery(privilegesQuery),
				databaseRealmGlobalGrantedQuery(),
				{
					sql:  databaseRealmEngineQuery,
					args: []driver.NamedValue{{Ordinal: 1, Value: database}},
					result: dbtest.QueryResult{
						Columns: []string{"engine"},
						Rows:    [][]driver.Value{{engine}},
					},
				},
			}
			db := openClickHouseSQLMock(t, c, queries, nil)
			writer := clickhouse.NewClickHouseWriter(db.SQL, database)

			err := writer.DropDatabaseRealm(t.Context())

			c.Assert(
				err,
				qt.ErrorMatches,
				`clickhouse: refusing to clean database "analytics" with unsupported engine "`+
					engine+`"`,
			)
			assertClickHouseSQLMockComplete(c, db, queries, nil)
		})
	}
}

func TestWriterDropDatabaseRealm_ExternalDependencyFailsBeforeMutation(t *testing.T) {
	tests := []struct {
		name       string
		objectName string
		engine     string
	}{
		{
			name:       "buffer table",
			objectName: "events_buffer",
			engine:     "Buffer",
		},
		{
			name:       "materialized view",
			objectName: "events_mv",
			engine:     "MaterializedView",
		},
		{
			name:       "merge table",
			objectName: "events_merge",
			engine:     "Merge",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := "analytics"
			privilegesQuery := databaseRealmPrivilegesQuery(database)
			externalArgs := []driver.NamedValue{
				{Ordinal: 1, Value: database},
			}
			queries := append(
				databaseRealmTargetPreflightQueries(database, privilegesQuery, "Atomic"),
				sqlMockQuery{
					sql:  databaseRealmExternalDependenciesQuery,
					args: externalArgs,
					result: dbtest.QueryResult{
						Columns: []string{"database", "name", "engine"},
						Rows:    [][]driver.Value{{"reporting", test.objectName, test.engine}},
					},
				},
			)
			db := openClickHouseSQLMock(t, c, queries, nil)
			writer := clickhouse.NewClickHouseWriter(db.SQL, database)

			err := writer.DropDatabaseRealm(t.Context())

			c.Assert(
				err,
				qt.ErrorMatches,
				`clickhouse: refusing to clean database "analytics": external object `+
					"`reporting`.`"+test.objectName+"`"+` with engine "`+test.engine+
					`" may depend on the cleanup realm`,
			)
			assertClickHouseSQLMockComplete(c, db, queries, nil)
		})
	}
}

func TestWriterDropDatabaseRealm_ProtectedDatabasesFailWithoutIO(t *testing.T) {
	databases := []string{
		"INFORMATION_SCHEMA",
		"_temporary_and_external_tables",
		"information_schema",
		"system",
	}

	for _, database := range databases {
		t.Run(database, func(t *testing.T) {
			c := qt.New(t)
			db := openClickHouseSQLMock(t, c, nil, nil)
			writer := clickhouse.NewClickHouseWriter(db.SQL, database)

			err := writer.DropDatabaseRealm(t.Context())

			c.Assert(err, qt.ErrorMatches, `clickhouse: refusing database-realm cleanup of protected database .*`)
			assertClickHouseSQLMockComplete(c, db, nil, nil)
		})
	}
}

func TestWriterDropDatabaseRealm_TemporaryObjectsFailBeforePersistentCatalogRead(t *testing.T) {
	c := qt.New(t)
	database := "analytics"
	privilegesQuery := databaseRealmPrivilegesQuery(database)
	queries := []sqlMockQuery{
		databaseRealmVersionResult("26.2.0.0"),
		databaseRealmGrantedQuery(privilegesQuery),
		databaseRealmGlobalGrantedQuery(),
		{
			sql:  databaseRealmEngineQuery,
			args: []driver.NamedValue{{Ordinal: 1, Value: database}},
			result: dbtest.QueryResult{
				Columns: []string{"engine"},
				Rows:    [][]driver.Value{{"Atomic"}},
			},
		},
		{
			sql: databaseRealmTemporaryObjectsQuery,
			result: dbtest.QueryResult{
				Columns: []string{"name"},
				Rows:    [][]driver.Value{{"shadow_events"}},
			},
		},
	}
	db := openClickHouseSQLMock(t, c, queries, nil)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(
		err,
		qt.ErrorMatches,
		`clickhouse: refusing database-realm cleanup while session-temporary objects exist: \["shadow_events"\]`,
	)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

func TestWriterDropDatabaseRealm_PostCleanupVisibilityLossFailsClosed(t *testing.T) {
	c := qt.New(t)
	database := "analytics"
	privilegesQuery := databaseRealmPrivilegesQuery(database)
	queryArgs := []driver.NamedValue{{Ordinal: 1, Value: database}}
	queries := append(
		databaseRealmPreflightQueries(database, privilegesQuery, "Atomic"),
		sqlMockQuery{
			sql:  databaseRealmObjectsQuery,
			args: queryArgs,
			result: dbtest.QueryResult{
				Columns: []string{"name", "engine", "create_table_query"},
				Rows: [][]driver.Value{
					{"events", "MergeTree", "CREATE TABLE analytics.events (id UInt64) ENGINE = MergeTree ORDER BY id"},
				},
			},
		},
		databaseRealmInventoryQuery(database,
			realmInventoryRow(database, "events", "MergeTree", "CREATE TABLE analytics.events (id UInt64) ENGINE = MergeTree ORDER BY id", "i1"),
		),
		sqlMockQuery{
			sql: privilegesQuery,
			result: dbtest.QueryResult{
				Columns: []string{"result"},
				Rows:    [][]driver.Value{{int64(0)}},
			},
		},
	)
	execs := []sqlMockExec{
		{sql: "DROP TABLE IF EXISTS `analytics`.`events` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0"},
	}
	db := openClickHouseSQLMock(t, c, queries, execs)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(err, qt.ErrorMatches, `clickhouse: verify database "analytics" remains fully visible: .*`)
	assertClickHouseSQLMockComplete(c, db, queries, execs)
}

func TestWriterDropDatabaseRealm_DropFailureStopsBeforeResidualVerification(t *testing.T) {
	c := qt.New(t)
	database := "analytics"
	dropErr := errors.New("drop failed")
	privilegesQuery := databaseRealmPrivilegesQuery(database)
	queries := append(
		databaseRealmPreflightQueries(database, privilegesQuery, "Atomic"),
		sqlMockQuery{
			sql:  databaseRealmObjectsQuery,
			args: []driver.NamedValue{{Ordinal: 1, Value: database}},
			result: dbtest.QueryResult{
				Columns: []string{"name", "engine", "create_table_query"},
				Rows: [][]driver.Value{
					{"events", "MergeTree", "CREATE TABLE analytics.events (id UInt64) ENGINE = MergeTree ORDER BY id"},
				},
			},
		},
		databaseRealmInventoryQuery(database,
			realmInventoryRow(database, "events", "MergeTree", "CREATE TABLE analytics.events (id UInt64) ENGINE = MergeTree ORDER BY id", "i1"),
		),
	)
	execs := []sqlMockExec{
		{sql: "DROP TABLE IF EXISTS `analytics`.`events` SYNC SETTINGS max_table_size_to_drop = 0, max_partition_size_to_drop = 0", err: dropErr},
	}
	db := openClickHouseSQLMock(t, c, queries, execs)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(err, qt.ErrorIs, dropErr)
	assertClickHouseSQLMockComplete(c, db, queries, execs)
}

func TestWriterDropDatabaseRealm_IsIdempotentWhenDatabaseIsEmpty(t *testing.T) {
	c := qt.New(t)
	database := "analytics"
	privilegesQuery := databaseRealmPrivilegesQuery(database)
	queryArgs := []driver.NamedValue{{Ordinal: 1, Value: database}}
	emptyObjectsQuery := sqlMockQuery{
		sql:    databaseRealmObjectsQuery,
		args:   queryArgs,
		result: dbtest.QueryResult{Columns: []string{"name", "engine", "create_table_query"}},
	}
	oneRun := append(
		databaseRealmPreflightQueries(database, privilegesQuery, "Atomic"),
		emptyObjectsQuery,
		databaseRealmInventoryQuery(database),
		databaseRealmGrantedQuery(privilegesQuery),
		databaseRealmGlobalGrantedQuery(),
		databaseRealmNoExternalDependencyQuery(database),
		emptyObjectsQuery,
	)
	queries := append(append(make([]sqlMockQuery, 0), oneRun...), oneRun...)
	db := openClickHouseSQLMock(t, c, queries, nil)
	writer := clickhouse.NewClickHouseWriter(db.SQL, database)

	firstErr := writer.DropDatabaseRealm(t.Context())
	secondErr := writer.DropDatabaseRealm(t.Context())

	c.Assert(firstErr, qt.IsNil)
	c.Assert(secondErr, qt.IsNil)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

func TestWriterDropDatabaseRealm_ClickHouse2410FailsClosedBeforeCatalogRead(t *testing.T) {
	c := qt.New(t)
	queries := []sqlMockQuery{
		databaseRealmVersionResult("24.10.2.80"),
	}
	db := openClickHouseSQLMock(t, c, queries, nil)
	writer := clickhouse.NewClickHouseWriter(db.SQL, "analytics")

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(
		err,
		qt.ErrorMatches,
		`clickhouse: refusing database-realm cleanup on server version "24\.10\.2\.80": `+
			`ClickHouse 24\.11 or newer is required to prove complete catalog visibility with CHECK GRANT`,
	)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

// An unreadable banner takes the ladder's lower arm and is refused there, which
// is the same decision the hand-rolled parser reached and a better reason for
// it: the old error said Ptah could not parse the string, which names Ptah's
// problem rather than the operator's. The version is still quoted, because a
// refusal that cannot say which server it refused is one nobody can act on
// (stokaro/ptah#916 item 3).
func TestWriterDropDatabaseRealm_UnparseableServerVersionFailsBeforeMutation(t *testing.T) {
	c := qt.New(t)
	queries := []sqlMockQuery{
		databaseRealmVersionResult("development"),
	}
	db := openClickHouseSQLMock(t, c, queries, nil)
	writer := clickhouse.NewClickHouseWriter(db.SQL, "analytics")

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(
		err,
		qt.ErrorMatches,
		`clickhouse: refusing database-realm cleanup on server version "development": `+
			`ClickHouse 24\.11 or newer is required to prove complete catalog visibility with CHECK GRANT`,
	)
	assertClickHouseSQLMockComplete(c, db, queries, nil)
}

func TestWriterDropDatabaseRealm_CanceledContext(t *testing.T) {
	c := qt.New(t)
	db := openClickHouseSQLMock(t, c, nil, nil)
	writer := clickhouse.NewClickHouseWriter(db.SQL, "analytics")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := writer.DropDatabaseRealm(ctx)

	c.Assert(err, qt.ErrorIs, context.Canceled)
	assertClickHouseSQLMockComplete(c, db, nil, nil)
}

func TestWriterDropDatabaseRealm_DryRunNeedsNoDatabase(t *testing.T) {
	c := qt.New(t)
	writer := clickhouse.NewClickHouseWriter(nil, "")
	writer.SetDryRun(true)

	err := writer.DropDatabaseRealm(t.Context())

	c.Assert(err, qt.IsNil)
}

func databaseRealmPrivilegesQuery(database string) string {
	return "CHECK GRANT SHOW DATABASES, SHOW TABLES, DROP TABLE, DROP VIEW, " +
		"DROP DICTIONARY ON `" + database + "`.*"
}

func databaseRealmGrantedQuery(privilegesQuery string) sqlMockQuery {
	return sqlMockQuery{
		sql: privilegesQuery,
		result: dbtest.QueryResult{
			Columns: []string{"result"},
			Rows:    [][]driver.Value{{int64(1)}},
		},
	}
}

func databaseRealmGlobalGrantedQuery() sqlMockQuery {
	return sqlMockQuery{
		sql: databaseRealmGlobalPrivilegesQuery,
		result: dbtest.QueryResult{
			Columns: []string{"result"},
			Rows:    [][]driver.Value{{int64(1)}},
		},
	}
}

func databaseRealmNoExternalDependencyQuery(database string) sqlMockQuery {
	args := []driver.NamedValue{
		{Ordinal: 1, Value: database},
	}
	return sqlMockQuery{
		sql:    databaseRealmExternalDependenciesQuery,
		args:   args,
		result: dbtest.QueryResult{Columns: []string{"database", "name", "engine"}},
	}
}

func databaseRealmVersionResult(version string) sqlMockQuery {
	return sqlMockQuery{
		sql: databaseRealmVersionQuery,
		result: dbtest.QueryResult{
			Columns: []string{"version()"},
			Rows:    [][]driver.Value{{version}},
		},
	}
}

// databaseRealmInventoryQuery is the reset's inventory of database, which
// the realm cleanup drops from, answering rows ([realmInventoryRow]).
func databaseRealmInventoryQuery(database string, rows ...[]driver.Value) sqlMockQuery {
	return sqlMockQuery{
		sql:    cleanupObjectsQuery,
		args:   []driver.NamedValue{{Ordinal: 1, Value: database}, {Ordinal: 2, Value: database}},
		result: dbtest.QueryResult{Columns: cleanupObjectsColumns, Rows: rows},
	}
}

// realmInventoryRow is one row of the reset's inventory of database, an
// Atomic database: an object whose UUID is uuid, which the objects named by
// dependents in the same database need to load.
func realmInventoryRow(database, name, engine, createSQL, uuid string, dependents ...string) []driver.Value {
	databases := make([]string, 0, len(dependents))
	for range dependents {
		databases = append(databases, database)
	}
	return []driver.Value{database, name, engine, createSQL, databases, append(make([]string, 0), dependents...), uuid, "Atomic"}
}

func databaseRealmPreflightQueries(
	database,
	privilegesQuery,
	engine string,
) []sqlMockQuery {
	return append(
		databaseRealmTargetPreflightQueries(database, privilegesQuery, engine),
		databaseRealmNoExternalDependencyQuery(database),
	)
}

func databaseRealmTargetPreflightQueries(
	database,
	privilegesQuery,
	engine string,
) []sqlMockQuery {
	return []sqlMockQuery{
		databaseRealmVersionResult("26.2.0.0"),
		databaseRealmGrantedQuery(privilegesQuery),
		databaseRealmGlobalGrantedQuery(),
		{
			sql:  databaseRealmEngineQuery,
			args: []driver.NamedValue{{Ordinal: 1, Value: database}},
			result: dbtest.QueryResult{
				Columns: []string{"engine"},
				Rows:    [][]driver.Value{{engine}},
			},
		},
		{
			sql:    databaseRealmTemporaryObjectsQuery,
			result: dbtest.QueryResult{Columns: []string{"name"}},
		},
	}
}

func openClickHouseSQLMock(
	t *testing.T,
	c *qt.C,
	queries []sqlMockQuery,
	execs []sqlMockExec,
) *dbtest.DB {
	var queryIndex atomic.Int64
	var execIndex atomic.Int64
	return dbtest.OpenOneConnectionWithExec(
		t,
		func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
			expected := queries[queryIndex.Add(1)-1]
			c.Check(normalizeSQL(query), qt.Equals, normalizeSQL(expected.sql))
			c.Check(normalizeSQLArgs(args), qt.DeepEquals, normalizeSQLArgs(expected.args))
			return expected.result, expected.err
		},
		func(query string, args []driver.NamedValue) (driver.Result, error) {
			expected := execs[execIndex.Add(1)-1]
			c.Check(normalizeSQL(query), qt.Equals, normalizeSQL(expected.sql))
			c.Check(normalizeSQLArgs(args), qt.DeepEquals, normalizeSQLArgs(expected.args))
			return driver.RowsAffected(0), expected.err
		},
	)
}

func assertClickHouseSQLMockComplete(
	c *qt.C,
	db *dbtest.DB,
	queries []sqlMockQuery,
	execs []sqlMockExec,
) {
	c.Check(db.QueryCount(), qt.Equals, len(queries))
	c.Check(db.ExecCount(), qt.Equals, len(execs))
}

func normalizeSQL(query string) string {
	return strings.Join(strings.Fields(query), " ")
}

func normalizeSQLArgs(args []driver.NamedValue) []driver.NamedValue {
	return append(make([]driver.NamedValue, 0), args...)
}

// A supplied capability set is the answer, and the banner is then read only to
// name a refusal. Both rows below contradict what the banner alone would say,
// which is the point: without them, a writer that ignored its set and always
// re-resolved would pass every test in this file (stokaro/ptah#916 item 3).
func TestWriterDropDatabaseRealm_UsesTheSuppliedCapabilitySet(t *testing.T) {
	// deniedPrivileges is the second query the run reaches once the gate lets it
	// past, and it belongs to the row that gets there rather than to a
	// condition inside the loop.
	deniedPrivileges := []sqlMockQuery{{
		sql: databaseRealmPrivilegesQuery("analytics"),
		result: dbtest.QueryResult{
			Columns: []string{"result"},
			Rows:    [][]driver.Value{{int64(0)}},
		},
	}}

	tests := []struct {
		name    string
		version string
		caps    capability.Capabilities
		then    []sqlMockQuery
		wantErr string
	}{
		{
			// The banner is below the step; the supplied set says the server
			// answers CHECK GRANT, so the gate lets the cleanup start and the
			// run fails later, on the privileges the mock denies.
			name:    "a set above the step beats an old banner",
			version: "24.10.2.80",
			caps:    capability.ClickHouse2411(),
			then:    deniedPrivileges,
			wantErr: "clickhouse: database-realm cleanup requires SHOW DATABASES, SHOW TABLES, " +
				"DROP TABLE, DROP VIEW, and DROP DICTIONARY on .*",
		},
		{
			// And the mirror: a modern banner with a set below the step is
			// refused at the gate.
			name:    "a set below the step beats a new banner",
			version: "26.7.3.19",
			caps:    capability.ClickHouse24(),
			wantErr: `clickhouse: refusing database-realm cleanup on server version "26\.7\.3\.19": ` +
				`ClickHouse 24\.11 or newer is required.*`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			queries := append([]sqlMockQuery{databaseRealmVersionResult(tt.version)}, tt.then...)
			db := openClickHouseSQLMock(t, c, queries, nil)
			writer := clickhouse.NewClickHouseWriterForRunnerWithCapabilities(db.SQL, "analytics", tt.caps)

			err := writer.DropDatabaseRealm(t.Context())

			c.Assert(err, qt.ErrorMatches, tt.wantErr)
			assertClickHouseSQLMockComplete(c, db, queries, nil)
		})
	}
}
