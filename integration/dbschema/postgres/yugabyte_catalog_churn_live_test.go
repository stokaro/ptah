//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/postgres"
	"ptah.run/internal/dbtarget"
)

// yugabyteChurnRuns is how many realm cleanups run, and yugabyteChurnStep
// how much later in each run than in the one before the catalog changes, so
// the change lands at a different point of each cleanup.
const (
	yugabyteChurnRuns = 10
	yugabyteChurnStep = 100 * time.Millisecond
)

// yugabyteChurnRunObjects are what each run creates for the cleanup to drop,
// one statement each, so that none shares a transaction with another. The
// drops first remove what a failed cleanup left, so every run is measured.
var yugabyteChurnRunObjects = []string{
	`DROP SCHEMA IF EXISTS app CASCADE`,
	`DROP TABLE IF EXISTS public.items`,
	`CREATE SCHEMA app`,
	`CREATE TABLE app.notes (id bigint PRIMARY KEY, body text)`,
	`CREATE INDEX notes_body ON app.notes (body)`,
	`CREATE VIEW app.note_ids AS SELECT id FROM app.notes`,
	`CREATE SEQUENCE app.counter`,
	`CREATE FUNCTION app.answer() RETURNS integer LANGUAGE sql AS 'SELECT 42'`,
	`CREATE TABLE public.items (id bigint PRIMARY KEY)`,
}

// yugabyteCatalogChange grants a privilege on churn.t and revokes it, on a
// connection of its own, after delay, and the returned wait answers how many
// of the two statements succeeded once they have run. Each is a breaking
// catalog change of this database alone, measured on YugabyteDB 2026.1.2: a
// transaction that began before it fails its next catalog read with SQLSTATE
// 40001 (MISMATCHED_SCHEMA), while the catalog version of every other
// database stays where it is. So the change does to a cleanup what a role
// created anywhere on the same server does, and disturbs no other test
// running there. It is one change in a run, as a role another test creates
// is: under changes that never stop, no attempt of a cleanup finishes.
func yugabyteCatalogChange(c *qt.C, ctx context.Context, db *sql.DB, delay time.Duration) func() int64 {
	c.Helper()
	conn, err := db.Conn(ctx)
	c.Assert(err, qt.IsNil)
	var changes atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		time.Sleep(delay)
		for _, statement := range []string{`GRANT SELECT ON churn.t TO PUBLIC`, `REVOKE SELECT ON churn.t FROM PUBLIC`} {
			_, execErr := conn.ExecContext(ctx, statement)
			changes.Add(countSucceeded(execErr))
		}
	}()
	return func() int64 {
		<-done
		c.Check(conn.Close(), qt.IsNil)
		return changes.Load()
	}
}

// countSucceeded is 1 for a statement that succeeded and 0 for one that
// failed, which the change ignores: a grant that lost a race with the
// cleanup's DDL changed nothing.
func countSucceeded(err error) int64 {
	if err != nil {
		return 0
	}
	return 1
}

// A realm cleanup on YugabyteDB finishes while another session changes the
// database's catalog. Held in a transaction, the cleanup fails its next
// catalog read after the change with SQLSTATE 40001 (MISMATCHED_SCHEMA); a
// shadow replay in CI met it through a role another test created on the same
// server. Each run cleans what it created, and the schema the cleanup keeps,
// where the change is made, stays.
func TestWriterDropDatabaseRealmKeeping_LiveFinishesUnderYugabyteCatalogChurn(t *testing.T) {
	c := qt.New(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	live := newPostgresWriterLiveDatabase(c, ctx, requirePostgresWriterFamilyLiveURL(c, dbtarget.YugabyteDB))
	c.Cleanup(live.cleanup)
	for _, statement := range []string{`CREATE SCHEMA churn`, `CREATE TABLE churn.t (id int)`} {
		_, err := live.db.ExecContext(ctx, statement)
		c.Assert(err, qt.IsNil)
	}
	writer := postgres.NewPostgreSQLWriter(live.db, "public")
	var failures []error
	var changes int64
	for run := range yugabyteChurnRuns {
		for _, statement := range yugabyteChurnRunObjects {
			_, err := live.db.ExecContext(ctx, statement)
			c.Assert(err, qt.IsNil, qt.Commentf("run %d: %s", run, statement))
		}
		wait := yugabyteCatalogChange(c, ctx, live.db, time.Duration(run)*yugabyteChurnStep)
		err := writer.DropDatabaseRealmKeeping(ctx, dbreset.Kept{Schemas: []string{"churn"}})
		changes += wait()
		failures = append(failures, wrapRun(run, err))
	}

	c.Assert(changes > yugabyteChurnRuns, qt.IsTrue, qt.Commentf("catalog changes: %d", changes))
	c.Assert(errors.Join(failures...), qt.IsNil)
	var schemas []string
	rows, err := live.db.QueryContext(ctx, `SELECT nspname FROM pg_namespace WHERE nspname IN ('app', 'churn', 'public') ORDER BY 1`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	for rows.Next() {
		var schema string
		c.Assert(rows.Scan(&schema), qt.IsNil)
		schemas = append(schemas, schema)
	}
	c.Assert(rows.Err(), qt.IsNil)
	c.Assert(schemas, qt.DeepEquals, []string{"churn", "public"})
}

// wrapRun names the run an error came from, and is nil for nil.
func wrapRun(run int, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("run %d: %w", run, err)
}
