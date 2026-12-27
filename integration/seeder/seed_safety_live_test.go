//go:build integration

package seeder_test

import (
	"context"
	"testing"
	"testing/fstest"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/revisiontable"
	"ptah.run/migration/seeder"
)

func seedSafetyTarget(c *qt.C, engine dbtarget.Engine) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbtarget.URL(c, engine))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	drop := func() {
		for _, table := range []string{revisiontable.Seeds, "seed_child", "seed_events"} {
			_, err := conn.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+table)
			c.Check(err, qt.IsNil)
		}
	}
	drop()
	c.Cleanup(drop)
	_, err = conn.ExecContext(c.Context(), "CREATE TABLE seed_events (v INT)")
	c.Assert(err, qt.IsNil)
	return conn
}

func TestSeedRefusesCollidingPathsLive_FailurePath(t *testing.T) {
	for _, tt := range []struct{ name, existing string }{
		{"selected", ""},
		{"recorded", "001_Users.dev.sql"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			conn := seedSafetyTarget(c, dbtarget.MySQL)
			_, err := conn.ExecContext(c.Context(), `CREATE TABLE schema_seeds (
 seed_path VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci PRIMARY KEY,
 env VARCHAR(128),checksum CHAR(64),applied_at TIMESTAMP)`)
			c.Assert(err, qt.IsNil)
			_, err = conn.ExecContext(c.Context(), "INSERT INTO schema_seeds(seed_path,checksum) VALUES (?, 'abc')", tt.existing)
			c.Assert(err, qt.IsNil)
			files := fstest.MapFS{
				"001_Users.dev.sql": {Data: []byte("INSERT INTO seed_events VALUES (1)")},
				"001_users.dev.sql": {Data: []byte("INSERT INTO seed_events VALUES (2)")},
			}
			delete(files, tt.existing)
			_, err = seeder.Apply(c.Context(), conn, files, seeder.Options{Env: "dev", Force: true})
			c.Assert(err, qt.ErrorMatches, `.*001_Users.dev.sql.*001_users.dev.sql.*`)
			var count int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM seed_events").Scan(&count), qt.IsNil)
			c.Assert(count, qt.Equals, 0)
			var recorded string
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT seed_path FROM schema_seeds").Scan(&recorded), qt.IsNil)
			c.Assert(recorded, qt.Equals, tt.existing)
		})
	}
}

func TestSeedStatementSafetyLive_FailurePath(t *testing.T) {
	for _, tt := range []struct {
		name       string
		engine     dbtarget.Engine
		statement  string
		idempotent bool
		want       string
	}{
		{"transaction", dbtarget.PostgreSQL, "COMMIT", false, "controls transaction state"},
		{"implicit commit", dbtarget.MySQL, "TRUNCATE TABLE seed_events", true, "implicitly"},
		{"mysql unknown column", dbtarget.MySQL, "INSERT INTO seed_events (missing) VALUES (2) ON DUPLICATE KEY UPDATE missing=2", true, "1054"},
		{"postgres no unique constraint", dbtarget.PostgreSQL, "CREATE TABLE seed_child (v INT REFERENCES seed_events(v))", true, "42830"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)
			conn := seedSafetyTarget(c, tt.engine)
			files := fstest.MapFS{"001_events.dev.sql": {Data: []byte("INSERT INTO seed_events VALUES (1); " + tt.statement + ";")}}
			_, err := seeder.Apply(c.Context(), conn, files, seeder.Options{Env: "dev", Idempotent: tt.idempotent})
			c.Assert(err, qt.ErrorMatches, "(?s).*"+tt.want+".*")
			var count int
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM seed_events").Scan(&count), qt.IsNil)
			c.Assert(count, qt.Equals, 0)
			c.Assert(conn.QueryRowContext(c.Context(), "SELECT COUNT(*) FROM schema_seeds").Scan(&count), qt.IsNil)
			c.Assert(count, qt.Equals, 0)
		})
	}
}

func TestSeedDistinctPathsLive_HappyPath(t *testing.T) {
	c := qt.New(t)
	conn := seedSafetyTarget(c, dbtarget.MySQL)
	_, err := conn.ExecContext(c.Context(), "CREATE TABLE schema_seeds (seed_path VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY, env VARCHAR(128),checksum CHAR(64),applied_at TIMESTAMP)")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), "ALTER TABLE seed_events ADD PRIMARY KEY (v)")
	c.Assert(err, qt.IsNil)
	files := fstest.MapFS{
		"001_Users.dev.sql":     {Data: []byte("INSERT INTO seed_events VALUES (1)")},
		"001_users.dev.sql":     {Data: []byte("INSERT INTO seed_events VALUES (2)")},
		"002_duplicate.dev.sql": {Data: []byte("INSERT INTO seed_events VALUES (3);INSERT INTO seed_events VALUES (2);")},
	}
	opts := seeder.Options{Env: "dev", Idempotent: true}
	result, err := seeder.Apply(c.Context(), conn, files, opts)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Applied, qt.HasLen, 3)
	result, err = seeder.Apply(c.Context(), conn, files, opts)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Skipped, qt.HasLen, 3)
	var rows int
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT count(*) FROM seed_events").Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 2)
}
