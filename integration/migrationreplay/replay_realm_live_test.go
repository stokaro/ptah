//go:build integration

package migrationreplay_test

import (
	"context"
	"fmt"
	"net/url"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/devclean"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/sqlident"
	"ptah.run/migration/migrationfile"
)

func TestWithReplayedSnapshot_ClickHouseLive(t *testing.T) {
	c := qt.New(t)
	admin, realm, database := openClickHouseReplayRealm(t)
	snapshot := fstest.MapFS{
		"1_realm.sql": {
			Data: []byte(`
CREATE TABLE events (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE VIEW event_ids AS SELECT id FROM events;
CREATE MATERIALIZED VIEW event_rollup ENGINE = MergeTree ORDER BY id AS SELECT id FROM events;
`),
		},
	}

	err := migrationreplay.WithReplayedSnapshot(
		t.Context(),
		realm,
		snapshot,
		migrationfile.DirFormatAtlas,
		func(conn *dbschema.DatabaseConnection, _ devclean.Baseline) error {
			var objectCount uint64
			queryErr := conn.QueryRowContext(
				t.Context(),
				`SELECT count()
				 FROM system.tables
				 WHERE database = ?
				   AND name IN ('events', 'event_ids', 'event_rollup')`,
				database,
			).Scan(&objectCount)
			c.Assert(queryErr, qt.IsNil)
			c.Assert(objectCount, qt.Equals, uint64(3))
			return nil
		},
	)

	c.Assert(err, qt.IsNil)
	var objectCount uint64
	err = realm.QueryRowContext(
		t.Context(),
		"SELECT count() FROM system.tables WHERE database = ? AND is_temporary = 0",
		database,
	).Scan(&objectCount)
	c.Assert(err, qt.IsNil)
	c.Assert(objectCount, qt.Equals, uint64(0))

	escapedDatabase := fmt.Sprintf("ptah_replay_escape_%d", time.Now().UnixNano())
	unsafeSnapshot := fstest.MapFS{
		"2_unsafe.sql": {
			Data: []byte(
				"CREATE TABLE local_first (id UInt64) ENGINE = MergeTree ORDER BY id;\n" +
					"CREATE DATABASE " + sqlident.Quote(platform.ClickHouse, escapedDatabase) + ";\n",
			),
		},
	}

	err = migrationreplay.WithReplayedSnapshot(
		t.Context(),
		realm,
		unsafeSnapshot,
		migrationfile.DirFormatAtlas,
		func(*dbschema.DatabaseConnection, devclean.Baseline) error {
			return nil
		},
	)

	c.Assert(err, qt.IsNotNil)
	c.Assert(
		err.Error(),
		qt.Contains,
		"clickhouse migration replay rejects CREATE DATABASE because its effects cannot be confined to the disposable database realm",
	)
	err = realm.QueryRowContext(
		t.Context(),
		"SELECT count() FROM system.tables WHERE database = ? AND is_temporary = 0",
		database,
	).Scan(&objectCount)
	c.Assert(err, qt.IsNil)
	c.Assert(objectCount, qt.Equals, uint64(0))
	var escapedCount uint64
	err = admin.QueryRowContext(
		t.Context(),
		"SELECT count() FROM system.databases WHERE name = ?",
		escapedDatabase,
	).Scan(&escapedCount)
	c.Assert(err, qt.IsNil)
	c.Assert(escapedCount, qt.Equals, uint64(0))
}

func TestWithReplayedSnapshot_SQLServerLive(t *testing.T) {
	c := qt.New(t)
	admin, realm := openSQLServerReplayRealm(t)
	snapshot := fstest.MapFS{
		"1_realm.sql": {
			Data: []byte(`
CREATE SCHEMA app;
CREATE TABLE app.events (id BIGINT PRIMARY KEY);
CREATE VIEW app.event_ids AS SELECT id FROM app.events;
CREATE SEQUENCE app.event_sequence AS BIGINT START WITH 1;
`),
		},
	}

	err := migrationreplay.WithReplayedSnapshot(
		t.Context(),
		realm,
		snapshot,
		migrationfile.DirFormatAtlas,
		func(conn *dbschema.DatabaseConnection, _ devclean.Baseline) error {
			var objectCount int
			queryErr := conn.QueryRowContext(t.Context(), `
SELECT COUNT(*)
FROM sys.objects
WHERE is_ms_shipped = 0
  AND type IN ('U', 'V', 'SO')
`).Scan(&objectCount)
			c.Assert(queryErr, qt.IsNil)
			c.Assert(objectCount, qt.Equals, 3)
			return nil
		},
	)

	c.Assert(err, qt.IsNil)
	var objectCount int
	err = realm.QueryRowContext(t.Context(), `
SELECT COUNT(*)
FROM sys.objects
WHERE is_ms_shipped = 0
  AND type IN ('U', 'V', 'SO')
`).Scan(&objectCount)
	c.Assert(err, qt.IsNil)
	c.Assert(objectCount, qt.Equals, 0)

	escapedDatabase := fmt.Sprintf("ptah_replay_escape_%d", time.Now().UnixNano())
	unsafeSnapshot := fstest.MapFS{
		"2_unsafe.sql": {
			Data: []byte(
				"CREATE TABLE dbo.local_first (id BIGINT PRIMARY KEY);\n" +
					"CREATE DATABASE " + sqlident.Quote(platform.SQLServer, escapedDatabase) + ";\n",
			),
		},
	}

	err = migrationreplay.WithReplayedSnapshot(
		t.Context(),
		realm,
		unsafeSnapshot,
		migrationfile.DirFormatAtlas,
		func(*dbschema.DatabaseConnection, devclean.Baseline) error {
			return nil
		},
	)

	c.Assert(err, qt.IsNotNil)
	c.Assert(
		err.Error(),
		qt.Contains,
		"sqlserver migration replay rejects CREATE DATABASE because its effects cannot be confined to the disposable database realm",
	)
	err = realm.QueryRowContext(t.Context(), `
SELECT COUNT(*)
FROM sys.objects
WHERE is_ms_shipped = 0
  AND type IN ('U', 'V', 'SO')
`).Scan(&objectCount)
	c.Assert(err, qt.IsNil)
	c.Assert(objectCount, qt.Equals, 0)
	var escapedCount int
	err = admin.QueryRowContext(
		t.Context(),
		"SELECT COUNT(*) FROM sys.databases WHERE name = @p1",
		escapedDatabase,
	).Scan(&escapedCount)
	c.Assert(err, qt.IsNil)
	c.Assert(escapedCount, qt.Equals, 0)
}

// A call that names the level below the schema and gives it NULL or DEFAULT
// sets its property on the schema. The cleanup keeps dbo, so the property would
// stay there and every later run would refuse the dev database; the replay
// refuses the call before the server sees it.
func TestWithReplayedSnapshot_SQLServerRefusesAPropertyOnASchema(t *testing.T) {
	for _, level := range []string{"NULL", "DEFAULT"} {
		t.Run(level, func(t *testing.T) {
			c := qt.New(t)
			_, realm := openSQLServerReplayRealm(t)
			snapshot := fstest.MapFS{
				"1_property.sql": {
					Data: []byte("CREATE TABLE dbo.kept (id INT PRIMARY KEY);\n" +
						"EXEC sp_addextendedproperty @name = N'owner', @value = N'x', @level0type = N'SCHEMA', @level0name = N'dbo', " +
						"@level1type = N'TABLE', @level1name = N'kept', @level2type = " + level + ";\n" +
						"EXEC sp_addextendedproperty @name = N'owner', @value = N'x', @level0type = N'SCHEMA', @level0name = N'dbo', " +
						"@level1type = " + level + ", @level1name = " + level + ";\n"),
				},
			}

			err := migrationreplay.WithReplayedSnapshot(t.Context(), realm, snapshot, migrationfile.DirFormatAtlas,
				func(*dbschema.DatabaseConnection, devclean.Baseline) error { return nil })

			c.Assert(err, qt.ErrorMatches, `(?s).*sqlserver migration replay rejects EXEC/EXECUTE sublanguage because its effects `+
				`cannot be confined to the disposable database realm.*`)
			var left int
			c.Assert(realm.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM sys.extended_properties").Scan(&left), qt.IsNil)
			c.Assert(left, qt.Equals, 0)
		})
	}
}

func openClickHouseReplayRealm(
	t *testing.T,
) (adminConnection, realmConnection *dbschema.DatabaseConnection, databaseName string) {
	c := qt.New(t)
	t.Helper()
	adminURL := dbtarget.URL(t, dbtarget.ClickHouse)
	admin, err := dbschema.ConnectToDatabase(t.Context(), adminURL)
	c.Assert(err, qt.IsNil)
	database := fmt.Sprintf("ptah_replay_%d", time.Now().UnixNano())
	quotedDatabase := sqlident.Quote(platform.ClickHouse, database)
	_, err = admin.ExecContext(t.Context(), "CREATE DATABASE "+quotedDatabase)
	c.Assert(err, qt.IsNil)

	parsedURL, err := url.Parse(adminURL)
	c.Assert(err, qt.IsNil)
	parsedURL.Path = "/" + database
	parsedURL.RawPath = ""
	realm, err := dbschema.ConnectToDatabase(t.Context(), parsedURL.String())
	c.Assert(err, qt.IsNil)

	t.Cleanup(func() {
		c.Check(realm.Close(), qt.IsNil)
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, cleanupErr := admin.ExecContext(
			cleanupCtx,
			"DROP DATABASE IF EXISTS "+quotedDatabase+" SYNC",
		)
		c.Check(cleanupErr, qt.IsNil)
		c.Check(admin.Close(), qt.IsNil)
	})
	return admin, realm, database
}

func openSQLServerReplayRealm(
	t *testing.T,
) (adminConnection, realmConnection *dbschema.DatabaseConnection) {
	c := qt.New(t)
	t.Helper()
	adminURL := dbtarget.URL(t, dbtarget.SQLServer)
	admin, err := dbschema.ConnectToDatabase(t.Context(), adminURL)
	c.Assert(err, qt.IsNil)
	database := fmt.Sprintf("ptah_replay_%d", time.Now().UnixNano())
	quotedDatabase := sqlident.Quote(platform.SQLServer, database)
	_, err = admin.ExecContext(t.Context(), "CREATE DATABASE "+quotedDatabase)
	c.Assert(err, qt.IsNil)

	parsedURL, err := url.Parse(adminURL)
	c.Assert(err, qt.IsNil)
	query := parsedURL.Query()
	query.Set("database", database)
	parsedURL.RawQuery = query.Encode()
	realm, err := dbschema.ConnectToDatabase(t.Context(), parsedURL.String())
	c.Assert(err, qt.IsNil)

	t.Cleanup(func() {
		c.Check(realm.Close(), qt.IsNil)
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, cleanupErr := admin.ExecContext(
			cleanupCtx,
			"ALTER DATABASE "+quotedDatabase+" SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "+
				"DROP DATABASE "+quotedDatabase,
		)
		c.Check(cleanupErr, qt.IsNil)
		c.Check(admin.Close(), qt.IsNil)
	})
	return admin, realm
}
