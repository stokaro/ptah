//go:build integration

package valuerounding_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/roundingscan"
)

// TestLockTakeKeepsWritersOutOfEveryTableLive takes the session lock of MySQL
// and MariaDB on two tables at once, as a statement that converts columns of
// both tables is bracketed, and writes to the first table from another
// session. The writer waits for the lock and gives up after a second, and once
// the lock is released the same write commits. On these engines a LOCK TABLES
// statement releases every lock the session held before it, so with a
// statement for each table the first table is open again when the second is
// locked, and the write commits at once.
func TestLockTakeKeepsWritersOutOfEveryTableLive(t *testing.T) {
	for _, name := range []string{"mysql", "mariadb"} {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			engine := lockingEngineNamed(c, name)
			target := engine.server.scratch(c, engine.table, engine.row, "CREATE TABLE orders (id int PRIMARY KEY)")
			conn, err := dbschema.ConnectToDatabase(c.Context(), target)
			c.Assert(err, qt.IsNil)
			defer dbschema.CloseAndWarn(conn)
			writer := pinnedSession(c, target)
			_, err = writer.ExecContext(c.Context(), engine.patient)
			c.Assert(err, qt.IsNil)
			lock := roundingscan.LockOf(name)
			var takeErr, lockedErr, releaseErr, releasedErr error

			err = conn.WithSessionOrCurrent(c.Context(), func(session *dbschema.DatabaseConnection) error {
				takeErr = lock.Take(c.Context(), session.Writer(), []string{"prices", "orders"})
				_, lockedErr = writer.ExecContext(c.Context(), "INSERT INTO prices VALUES (2, 1234.543)")
				releaseErr = lock.Release(c.Context(), session.Writer())
				_, releasedErr = writer.ExecContext(c.Context(), "INSERT INTO prices VALUES (2, 1234.543)")
				return nil
			})

			c.Assert(err, qt.IsNil)
			c.Assert(takeErr, qt.IsNil)
			c.Assert(lockedErr, qt.ErrorMatches, engine.timedOut)
			c.Assert(releaseErr, qt.IsNil)
			c.Assert(releasedErr, qt.IsNil)
			c.Assert(read(c, target, engine.readBack), qt.Equals, "1234.543,1.500")
		})
	}
}

// lockingEngineNamed is the engine of lockingEngines with the name.
func lockingEngineNamed(c *qt.C, name string) lockingEngine {
	c.Helper()
	at := slices.IndexFunc(lockingEngines, func(engine lockingEngine) bool { return engine.name == name })
	c.Assert(at, qt.Not(qt.Equals), -1, qt.Commentf("no locking engine %q", name))
	return lockingEngines[at]
}
