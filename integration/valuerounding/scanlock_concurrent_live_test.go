//go:build integration

package valuerounding_test

import (
	"testing"
	"time"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/dbschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/dispatchwitness"
	"ptah.run/migration/migrator"
)

// TestApplyPlansConvertOneAfterTheOtherSQLServerLive runs two applies of the
// same change on SQL Server at once, from two sessions. When the first is
// about to send its ALTER COLUMN, after its lock and its last read, a reader
// that gives up on a lock after a second reads the table, and the second
// apply starts; the first sends its statement once the second waits for the
// first's session. The second waits for the lock the first holds and then
// converts the column again, so both applies succeed. With a shared table
// lock alone, both runs hold it, each ALTER COLUMN waits for the other's
// lock, and the server ends one of them as a deadlock victim (1205). With an
// exclusive table lock, the reader gives up (1222).
func TestApplyPlansConvertOneAfterTheOtherSQLServerLive(t *testing.T) {
	c := qt.New(t)
	engine := lockingEngineNamed(c, "sqlserver")
	target := engine.server.scratch(c, engine.table, engine.row)
	first, second := applyConnection(c, target), applyConnection(c, target)
	firstPlan, secondPlan := lowerScalePlan(c, first, engine.declared), lowerScalePlan(c, second, engine.declared)
	reader := pinnedSession(c, target)
	_, err := reader.ExecContext(c.Context(), engine.patient)
	c.Assert(err, qt.IsNil)
	var rows string
	var readErr, secondErr error
	secondDone := make(chan struct{})
	ctx := dispatchwitness.With(c.Context(), func() {
		readErr = reader.QueryRowContext(c.Context(), "SELECT CAST(COUNT(*) AS varchar(10)) FROM prices").Scan(&rows)
		go func() {
			defer close(secondDone)
			secondErr = secondPlan.Execute(c.Context(), second, migrator.MigrationTxModeFile)
		}()
		waitForABlockedSession(c, target)
	})

	firstErr := firstPlan.Execute(ctx, first, migrator.MigrationTxModeFile)
	<-secondDone

	c.Assert(readErr, qt.IsNil)
	c.Assert(rows, qt.Equals, "1")
	c.Assert(firstErr, qt.IsNil)
	c.Assert(secondErr, qt.IsNil)
	c.Assert(read(c, target, engine.readBack), qt.Equals, engine.converted)
}

// applyConnection is a connection of its own to database, closed when the
// test ends.
func applyConnection(c *qt.C, database string) *dbschema.DatabaseConnection {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), database)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	return conn
}

// lowerScalePlan plans, on conn, the one statement that gives prices.amount
// the type declared.
func lowerScalePlan(c *qt.C, conn *dbschema.DatabaseConnection, declared string) atlasschema.ApplyPlan {
	c.Helper()
	plan, err := atlasschema.PlanApply(c.Context(), conn, atlasschema.ApplyOptions{
		Desired: lowerScaleAs(declared), Runtime: must.Must(builtin.New()),
	})
	c.Assert(err, qt.IsNil)
	c.Assert(must.Must(plan.Statements()), qt.HasLen, 1)
	return plan
}

// waitForABlockedSession waits, for up to half a minute, until a request on
// database waits for a lock another session holds.
func waitForABlockedSession(c *qt.C, database string) {
	c.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for read(c, database, "SELECT CAST(COUNT(*) AS varchar(10)) FROM sys.dm_exec_requests "+
		"WHERE blocking_session_id <> 0 AND database_id = DB_ID()") == "0" {
		c.Assert(time.Now().Before(deadline), qt.IsTrue, qt.Commentf("no session waited for a lock"))
		time.Sleep(50 * time.Millisecond)
	}
}
