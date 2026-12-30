//go:build integration

package migrationreplay_test

import (
	"database/sql"
	"testing"
	"testing/fstest"
	"time"

	qt "github.com/frankban/quicktest"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the pgx driver for database/sql

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/devclean"
	"ptah.run/internal/migrationreplay"
	"ptah.run/migration/migrationfile"
)

// TestWithReplayedSnapshot_PostgresCleanupOutlivesTheGraceLive pins that the
// cleanup after a successful replay runs as long as the work takes while the
// command is still waiting for it. A lock another session holds on a replayed
// table keeps the cleanup's DROP waiting for longer than
// [devclean.CleanupGrace], which stands in for a large schema over a slow link:
// both make the cleanup outlast any fixed budget of that size.
func TestWithReplayedSnapshot_PostgresCleanupOutlivesTheGraceLive(t *testing.T) {
	c := qt.New(t)
	realmURL := dbtarget.ScratchDSN(c, dbtarget.PostgreSQL)
	realm, err := dbschema.ConnectToDatabase(c.Context(), realmURL)
	c.Assert(err, qt.IsNil)
	defer dbschema.CloseAndWarn(realm)
	blocker, err := sql.Open("pgx", realmURL)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(blocker.Close(), qt.IsNil) }()
	holdFor := devclean.CleanupGrace + 3*time.Second
	snapshot := fstest.MapFS{
		"1_events.sql": {Data: []byte("CREATE TABLE events (id bigint PRIMARY KEY);\n")},
	}
	var cleanupStarted time.Time
	released := make(chan error, 1)

	err = migrationreplay.WithReplayedSnapshot(
		c.Context(),
		realm,
		snapshot,
		migrationfile.DirFormatAtlas,
		func(*dbschema.DatabaseConnection, devclean.Baseline) error {
			tx, beginErr := blocker.BeginTx(c.Context(), nil)
			c.Assert(beginErr, qt.IsNil)
			_, lockErr := tx.ExecContext(c.Context(), "LOCK TABLE events IN ACCESS SHARE MODE")
			c.Assert(lockErr, qt.IsNil)
			time.AfterFunc(holdFor, func() { released <- tx.Rollback() })
			cleanupStarted = time.Now()
			return nil
		},
	)

	c.Assert(err, qt.IsNil)
	c.Assert(time.Since(cleanupStarted) >= holdFor, qt.IsTrue)
	c.Assert(<-released, qt.IsNil)
	var tableCount int
	err = blocker.QueryRowContext(
		c.Context(),
		"SELECT count(*) FROM pg_tables WHERE schemaname = 'public'",
	).Scan(&tableCount)
	c.Assert(err, qt.IsNil)
	c.Assert(tableCount, qt.Equals, 0)
}
