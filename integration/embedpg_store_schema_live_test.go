//go:build integration

package integration_test

import (
	"database/sql"
	"sync"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform/capability"
	"ptah.run/engine/builtin"
	"ptah.run/internal/dbtarget"
	"ptah.run/internal/embedpg"
	"ptah.run/internal/embedstore"
)

// TestEnsureSchema_ConcurrentFirstRunsLive starts several workers on a database
// without the store's tables. Each of them may create a table first, and
// PostgreSQL refuses the second CREATE TABLE of one name that meets the first,
// IF NOT EXISTS or not. The meeting is a matter of time, so each round begins on
// a fresh database with every worker released at once.
func TestEnsureSchema_ConcurrentFirstRunsLive(t *testing.T) {
	const rounds, workers = 5, 8
	for range rounds {
		c := qt.New(t)
		db, err := sql.Open("pgx", dbtarget.ScratchDSN(c, dbtarget.PostgreSQL))
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
		store := embedpg.NewStore(db)
		runtime := must.Must(builtin.New())
		caps := capability.ForDialect(embedpg.Dialect)
		// A session per worker before the release, so that none of them starts
		// late for having to connect.
		db.SetMaxIdleConns(workers)
		sessions := make([]*sql.Conn, workers)
		for worker := range workers {
			sessions[worker], err = db.Conn(c.Context())
			c.Assert(err, qt.IsNil)
		}
		for _, session := range sessions {
			c.Assert(session.Close(), qt.IsNil)
		}
		release := make(chan struct{})
		results := make([]error, workers)
		var finished sync.WaitGroup
		for worker := range workers {
			finished.Go(func() {
				<-release
				results[worker] = store.EnsureSchema(c.Context(), runtime, caps)
			})
		}
		close(release)
		finished.Wait()

		c.Assert(results, qt.DeepEquals, make([]error, workers))
		var tables int
		c.Assert(db.QueryRowContext(c.Context(), `SELECT count(to_regclass(name)) FROM unnest($1::text[]) AS name`,
			[]string{embedstore.GenerationTable, embedstore.RunTable, embedstore.EventTable, embedstore.PointerTable}).Scan(&tables), qt.IsNil)
		c.Assert(tables, qt.Equals, 4)
	}
}
