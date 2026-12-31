//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbreset"
	"ptah.run/internal/dbschema/postgres"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/sqlrunner"
)

const yugabyteChurnRuns = 10

// yugabyteChurnRunObjects are what each run creates for the cleanup to drop,
// one statement each, so that none shares a transaction with another. The
// drops first remove what an earlier test on the same database left.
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

// yugabyteChurnSession changes the catalog on another connection between
// reads in a real cleanup. Move the change one query later on each run.
// Fixed delays can put most changes after a fast cleanup has returned.
type yugabyteChurnSession struct {
	sqlrunner.Runner
	catalog   *sql.DB
	remaining int
	changes   int
}

func (s *yugabyteChurnSession) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	s.remaining--
	if s.remaining == 0 {
		// The writer holds its own session. This grant and its revocation
		// change only the test database, so other databases keep their
		// catalog versions. A single disturbance lets a retry make progress.
		for _, statement := range []string{`GRANT SELECT ON churn.t TO PUBLIC`, `REVOKE SELECT ON churn.t FROM PUBLIC`} {
			if _, err := s.catalog.ExecContext(ctx, statement); err != nil {
				return nil, fmt.Errorf("change YugabyteDB catalog during cleanup: %w", err)
			}
		}
		s.changes = 1
	}
	return s.Runner.QueryContext(ctx, query, args...)
}

// A realm cleanup on YugabyteDB finishes while another session changes the
// database's catalog. Held in a transaction, the cleanup fails its next
// catalog read after the change with SQLSTATE 40001 (MISMATCHED_SCHEMA); a
// shadow replay in CI met it through a role another test created on the same
// server. Each run cleans what it created, and the schema the cleanup keeps,
// where the change is made, stays.
//
// Each run's result and the schemas it left are asserted as soon as it ends.
// Collected for the end of the test, a cleanup that left "public" absent was
// hidden behind the next run's `schema "public" does not exist`.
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
	conn, err := live.db.Conn(ctx)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(conn.Close(), qt.IsNil) }()
	var changes int
	for run := range yugabyteChurnRuns {
		for _, statement := range yugabyteChurnRunObjects {
			_, err := live.db.ExecContext(ctx, statement)
			c.Assert(err, qt.IsNil, qt.Commentf("run %d: %s", run, statement))
		}
		session := &yugabyteChurnSession{
			Runner: sqlrunner.NewConn(ctx, conn), catalog: live.db, remaining: run + 1,
		}
		writer := postgres.NewPostgreSQLWriterForRunner(session, "public")
		err := writer.DropDatabaseRealmKeeping(ctx, dbreset.Kept{Schemas: []string{"churn"}})
		changes += session.changes
		c.Assert(err, qt.IsNil, qt.Commentf("run %d", run))
		c.Assert(churnSchemas(c, ctx, live.db), qt.DeepEquals, []string{"churn", "public"}, qt.Commentf("run %d", run))
	}

	t.Logf("%d of %d cleanups overlapped a catalog change", changes, yugabyteChurnRuns)
	c.Assert(changes > yugabyteChurnRuns/2, qt.IsTrue, qt.Commentf("cleanups with an overlapping catalog change: %d", changes))
}

// churnSchemas reads which of the schemas a churn run creates or keeps exist.
func churnSchemas(c *qt.C, ctx context.Context, db *sql.DB) []string {
	c.Helper()
	rows, err := db.QueryContext(ctx, `SELECT nspname FROM pg_namespace WHERE nspname IN ('app', 'churn', 'public') ORDER BY 1`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var schemas []string
	for rows.Next() {
		var schema string
		c.Assert(rows.Scan(&schema), qt.IsNil)
		schemas = append(schemas, schema)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return schemas
}
