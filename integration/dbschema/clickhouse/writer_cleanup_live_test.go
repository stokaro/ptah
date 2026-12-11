//go:build integration

package clickhouse_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"slices"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/dbschema/clickhouse"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/schemaclean"
	"ptah.run/internal/sqlident"
)

func TestWriterDropDatabaseRealm_Live(t *testing.T) {
	c := qt.New(t)
	db, database := openLiveClickHouseRealmDatabase(t, dbtarget.ClickHouse)
	writer := clickhouse.NewClickHouseWriter(db, database)

	err := writer.DropDatabaseRealm(t.Context())
	c.Assert(err, qt.IsNil)

	table := sqlident.Qualified(platform.ClickHouse, database, "events'raw")
	view := sqlident.Qualified(platform.ClickHouse, database, "events_view")
	materializedView := sqlident.Qualified(platform.ClickHouse, database, "events_mv")
	statements := []string{
		"CREATE TABLE " + table + " (id UInt64) ENGINE = MergeTree ORDER BY id",
		"CREATE VIEW " + view + " AS SELECT id FROM " + table,
		"CREATE MATERIALIZED VIEW " + materializedView +
			" ENGINE = Memory AS SELECT id FROM " + table,
	}
	for _, statement := range statements {
		_, err = db.ExecContext(t.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("execute ClickHouse fixture statement: %s", statement))
	}

	err = writer.DropDatabaseRealm(t.Context())
	c.Assert(err, qt.IsNil)
	err = writer.DropDatabaseRealm(t.Context())
	c.Assert(err, qt.IsNil)

	var objectCount uint64
	err = db.QueryRowContext(
		t.Context(),
		"SELECT count() FROM system.tables WHERE database = ? AND is_temporary = 0",
		database,
	).Scan(&objectCount)
	c.Assert(err, qt.IsNil)
	c.Assert(objectCount, qt.Equals, uint64(0))
}

func TestWriterDropDatabaseRealm_RejectsExternalDependencyLive(t *testing.T) {
	db, database := openLiveClickHouseRealmDatabase(t, dbtarget.ClickHouse)
	writer := clickhouse.NewClickHouseWriter(db, database)
	tests := []struct {
		name            string
		engine          string
		objectName      string
		createStatement func(string, string, string) string
	}{
		{
			name:       "buffer table",
			engine:     "Buffer",
			objectName: "events_buffer",
			createStatement: func(externalObject, _, targetDatabase string) string {
				return "CREATE TABLE " + externalObject +
					" (id UInt64) ENGINE = Buffer('" + targetDatabase +
					"', 'events', 1, 1, 10, 1, 10, 1, 1000000)"
			},
		},
		{
			name:       "merge table",
			engine:     "Merge",
			objectName: "events_merge",
			createStatement: func(externalObject, _, targetDatabase string) string {
				return "CREATE TABLE " + externalObject +
					" (id UInt64) ENGINE = Merge('" + targetDatabase + "', '^events$')"
			},
		},
		{
			name:       "view",
			engine:     "View",
			objectName: "events_view",
			createStatement: func(externalObject, targetTable, _ string) string {
				return "CREATE VIEW " + externalObject + " AS SELECT id FROM " + targetTable
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			externalDatabase := fmt.Sprintf(
				"ptah_realm_external_%s_%d",
				test.name,
				time.Now().UnixNano(),
			)
			quotedExternalDatabase := sqlident.Quote(platform.ClickHouse, externalDatabase)
			_, err := db.ExecContext(t.Context(), "CREATE DATABASE "+quotedExternalDatabase)
			c.Assert(err, qt.IsNil)
			table := sqlident.Qualified(platform.ClickHouse, database, "events")
			c.Cleanup(func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				_, cleanupErr := db.ExecContext(
					cleanupCtx,
					"DROP DATABASE IF EXISTS "+quotedExternalDatabase+" SYNC",
				)
				c.Check(cleanupErr, qt.IsNil)
				_, cleanupErr = db.ExecContext(
					cleanupCtx,
					"DROP TABLE IF EXISTS "+table+" SYNC",
				)
				c.Check(cleanupErr, qt.IsNil)
			})

			externalObject := sqlident.Qualified(
				platform.ClickHouse,
				externalDatabase,
				test.objectName,
			)
			_, err = db.ExecContext(
				t.Context(),
				"CREATE TABLE "+table+" (id UInt64) ENGINE = MergeTree ORDER BY id",
			)
			c.Assert(err, qt.IsNil)
			_, err = db.ExecContext(
				t.Context(),
				test.createStatement(externalObject, table, database),
			)
			c.Assert(err, qt.IsNil)

			err = writer.DropDatabaseRealm(t.Context())

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Contains, "external object "+externalObject)
			c.Assert(err.Error(), qt.Contains, `engine "`+test.engine+`"`)
			var objectCount uint64
			err = db.QueryRowContext(
				t.Context(),
				"SELECT count() FROM system.tables WHERE database = ? AND is_temporary = 0",
				database,
			).Scan(&objectCount)
			c.Assert(err, qt.IsNil)
			c.Assert(objectCount, qt.Equals, uint64(1))
		})
	}
}

func TestWriterDropDatabaseRealm_RejectsLegacyServerLive(t *testing.T) {
	c := qt.New(t)
	db, database := openLiveClickHouseRealmDatabase(
		t,
		dbtarget.ClickHouse2410,
	)
	writer := clickhouse.NewClickHouseWriter(db, database)
	table := sqlident.Qualified(platform.ClickHouse, database, "events")
	_, err := db.ExecContext(
		t.Context(),
		"CREATE TABLE "+table+" (id UInt64) ENGINE = MergeTree ORDER BY id",
	)
	c.Assert(err, qt.IsNil)

	err = writer.DropDatabaseRealm(t.Context())

	c.Assert(err, qt.IsNotNil)
	c.Assert(
		err.Error(),
		qt.Contains,
		"ClickHouse 24.11 or newer is required to prove complete catalog visibility with CHECK GRANT",
	)
	var objectCount uint64
	err = db.QueryRowContext(
		t.Context(),
		"SELECT count() FROM system.tables WHERE database = ? AND is_temporary = 0",
		database,
	).Scan(&objectCount)
	c.Assert(err, qt.IsNil)
	c.Assert(objectCount, qt.Equals, uint64(1))
}

// TestWriterDropAllTablesDropsEveryEngineLive pins that the reset every replay
// runs before it empties the database whatever engine each object has. Each
// object below stands in system.tables on 26.11 and 24.10, and the servers
// refuse three drop orders: the table a dictionary reads before the
// dictionary, the dictionary a Dictionary-engine table reads before that
// table, and the dictionary a DEFAULT calls with dictGet before that table
// (code 630). The URL table names a port nothing listens on, and creating it
// dials nothing.
func TestWriterDropAllTablesDropsEveryEngineLive(t *testing.T) {
	for _, server := range []dbtarget.Engine{dbtarget.ClickHouse, dbtarget.ClickHouse2410} {
		t.Run(server.String(), func(t *testing.T) {
			c := qt.New(t)
			db, database := openLiveClickHouseRealmDatabase(t, server)
			// Creating a table of the Dictionary engine loads the dictionary,
			// which connects back to the server as the user it names.
			address, err := url.Parse(dbtarget.URL(t, server))
			c.Assert(err, qt.IsNil)
			password, _ := address.User.Password()
			credentials := " USER '" + address.User.Username() + "' PASSWORD '" + password + "'"
			name := func(object string) string { return sqlident.Qualified(platform.ClickHouse, database, object) }
			quotedDatabase := sqlident.Quote(platform.ClickHouse, database)
			statements := []string{
				"CREATE TABLE " + name("source") + " (id UInt64, v String) ENGINE = MergeTree ORDER BY id",
				"CREATE TABLE " + name("merged") + " AS " + name("source") + " ENGINE = Merge(" + quotedDatabase + ", '^source$')",
				"CREATE TABLE " + name("buffered") + " AS " + name("source") +
					" ENGINE = Buffer(" + quotedDatabase + ", source, 1, 10, 100, 10000, 1000000, 10000000, 100000000)",
				"CREATE TABLE " + name("distributed") + " AS " + name("source") +
					" ENGINE = Distributed(default, " + quotedDatabase + ", source)",
				"CREATE TABLE " + name("nothing") + " (id UInt64) ENGINE = Null",
				"CREATE TABLE " + name("members") + " (id UInt64) ENGINE = Set",
				"CREATE TABLE " + name("joined") + " (id UInt64, v String) ENGINE = Join(ANY, LEFT, id)",
				"CREATE TABLE " + name("rocks") + " (id UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY id",
				"CREATE TABLE " + name("generated") + " (id UInt64) ENGINE = GenerateRandom",
				"CREATE TABLE " + name("remote_csv") + " (id UInt64) ENGINE = URL('http://127.0.0.1:9/x.csv', CSV)",
				"CREATE TABLE " + name("local_csv") + " (id UInt64) ENGINE = File(CSV)",
				"CREATE DICTIONARY " + name("lookup") + " (id UInt64, v String) PRIMARY KEY id " +
					"SOURCE(CLICKHOUSE(DB '" + database + "' TABLE 'source'" + credentials + ")) LIFETIME(0) LAYOUT(FLAT())",
				"CREATE TABLE " + name("lookup_table") + " (id UInt64, v String) ENGINE = Dictionary(" + name("lookup") + ")",
				"CREATE TABLE " + name("enriched") + " (id UInt64, v String DEFAULT dictGet('" + database +
					".lookup', 'v', id)) ENGINE = MergeTree ORDER BY id",
				"CREATE VIEW " + name("over_merged") + " AS SELECT id FROM " + name("merged"),
				"CREATE MATERIALIZED VIEW " + name("stored") + " ENGINE = MergeTree ORDER BY id AS SELECT id FROM " + name("source"),
			}
			for _, statement := range statements {
				_, err := db.ExecContext(t.Context(), statement)
				c.Assert(err, qt.IsNil, qt.Commentf("execute ClickHouse fixture statement: %s", statement))
			}

			// The plan a cleanup shows names what the reset drops: the reader's
			// tables and views, and the writer's catalog for the rest, the
			// storage table of the materialized view among them, named after
			// the view's UUID.
			var storedUUID string
			err = db.QueryRowContext(
				t.Context(),
				"SELECT toString(uuid) FROM system.tables WHERE database = ? AND name = 'stored'",
				database,
			).Scan(&storedUUID)
			c.Assert(err, qt.IsNil)
			address.Path = "/" + database
			conn, err := dbschema.ConnectToDatabase(t.Context(), address.String())
			c.Assert(err, qt.IsNil)
			t.Cleanup(func() { c.Check(conn.Close(), qt.IsNil) })
			plan, err := schemaclean.Inspect(t.Context(), conn)
			c.Assert(err, qt.IsNil)
			planned := make([]string, 0, len(plan.Objects))
			for _, object := range plan.Objects {
				planned = append(planned, object.Type+" "+object.Name)
			}
			slices.Sort(planned)
			c.Assert(planned, qt.DeepEquals, []string{
				"dictionary lookup",
				"materialized_view stored",
				"table .inner_id." + storedUUID,
				"table buffered",
				"table distributed",
				"table enriched",
				"table generated",
				"table joined",
				"table local_csv",
				"table lookup_table",
				"table members",
				"table merged",
				"table nothing",
				"table remote_csv",
				"table rocks",
				"table source",
				"view over_merged",
			})

			err = clickhouse.NewClickHouseWriter(db, database).DropAllTables(t.Context())
			c.Assert(err, qt.IsNil)

			var remaining []string
			rows, err := db.QueryContext(t.Context(),
				"SELECT name || ' (' || engine || ')' FROM system.tables WHERE database = ? ORDER BY name", database)
			c.Assert(err, qt.IsNil)
			for rows.Next() {
				var object string
				c.Assert(rows.Scan(&object), qt.IsNil)
				remaining = append(remaining, object)
			}
			c.Assert(rows.Err(), qt.IsNil)
			c.Assert(rows.Close(), qt.IsNil)
			c.Assert(remaining, qt.HasLen, 0)
		})
	}
}

func openLiveClickHouseRealmDatabase(t *testing.T, server dbtarget.Engine) (*sql.DB, string) {
	c := qt.New(t)
	t.Helper()
	adminURL := dbtarget.URL(t, server)

	admin, err := sql.Open("clickhouse", adminURL)
	c.Assert(err, qt.IsNil)
	c.Assert(admin.PingContext(t.Context()), qt.IsNil)

	database := fmt.Sprintf("ptah_realm_%d", time.Now().UnixNano())
	quotedDatabase := sqlident.Quote(platform.ClickHouse, database)
	_, err = admin.ExecContext(t.Context(), "CREATE DATABASE "+quotedDatabase)
	c.Assert(err, qt.IsNil)

	parsedURL, err := url.Parse(adminURL)
	c.Assert(err, qt.IsNil)
	parsedURL.Path = "/" + database
	parsedURL.RawPath = ""
	db, err := sql.Open("clickhouse", parsedURL.String())
	c.Assert(err, qt.IsNil)
	c.Assert(db.PingContext(t.Context()), qt.IsNil)

	t.Cleanup(func() {
		c.Check(db.Close(), qt.IsNil)
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, cleanupErr := admin.ExecContext(
			cleanupCtx,
			"DROP DATABASE IF EXISTS "+quotedDatabase+" SYNC",
		)
		c.Check(cleanupErr, qt.IsNil)
		c.Check(admin.Close(), qt.IsNil)
	})
	return db, database
}
