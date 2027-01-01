package dblock

// White-box testing required: every engine with a lock needs a server to take
// it. These tests replace the lookup of the lock services with a fake one, so
// what dblock does around a service is checked without a server.

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/dblockext"
	"ptah.run/internal/dbschema/dbtest"
)

// lockSQLiteWith gives SQLite, which has no lock of its own, the services for
// the rest of the test.
func lockSQLiteWith(c *qt.C, services dblockext.Services) {
	c.Helper()
	services.Dialects = []string{platform.SQLite}
	shipped := lookup
	lookup = func(dialect string) dblockext.Services {
		if dialect == platform.SQLite {
			return services
		}
		return shipped(dialect)
	}
	c.Cleanup(func() { lookup = shipped })
}

// connection is a pool of the dialect it names, the part of a
// *dbschema.DatabaseConnection that Acquire reads. It counts the sessions it
// hands out.
type connection struct {
	db       *sql.DB
	dialect  string
	sessions atomic.Int64
}

func (c *connection) Info() catalog.ServerInfo { return catalog.ServerInfo{Dialect: c.dialect} }

func (c *connection) Conn(ctx context.Context) (*sql.Conn, error) {
	c.sessions.Add(1)
	return c.db.Conn(ctx)
}

func openConnection(c *qt.C, dialect string) *connection {
	c.Helper()
	db := dbtest.Open(c, func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
		return dbtest.QueryResult{}, nil
	})
	return &connection{db: db.SQL, dialect: dialect}
}

// call is one call a fake lock service received.
type call struct {
	op      string
	session dblockext.Session
	request dblockext.Request
}

// sessionLock is the session lock of the engine: it records its calls, and
// answers an acquisition with request.Held when held says another session has
// the lock.
type sessionLock struct {
	held bool

	mu    sync.Mutex
	calls []call
}

func (l *sessionLock) record(op string, session dblockext.Session, request dblockext.Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, call{op: op, session: session, request: request})
}

// since returns the calls after the first n.
func (l *sessionLock) since(n int) []call {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]call(nil), l.calls[n:]...)
}

func (l *sessionLock) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.calls)
}

func (l *sessionLock) Acquire(_ context.Context, session dblockext.Session, request dblockext.Request) error {
	l.record("acquire", session, request)
	if l.held {
		return request.Held
	}
	return nil
}

func (l *sessionLock) Release(_ context.Context, session dblockext.Session, request dblockext.Request) error {
	l.record("release", session, request)
	return nil
}

// separateLock is a lock held by a session of the service's own.
type separateLock struct {
	hold     *hold
	requests []dblockext.Request
}

func (l *separateLock) Acquire(_ context.Context, _ dblockext.Pool, request dblockext.Request) (dblockext.Hold, error) {
	l.requests = append(l.requests, request)
	return l.hold, nil
}

type hold struct {
	lostCh   chan struct{}
	lost     atomic.Bool
	releases atomic.Int64
}

func (h *hold) Lost() <-chan struct{}         { return h.lostCh }
func (h *hold) Held() bool                    { return !h.lost.Load() }
func (h *hold) Release(context.Context) error { h.releases.Add(1); return nil }

func (h *hold) lose() {
	h.lost.Store(true)
	close(h.lostCh)
}

// An engine's lock is reported by Supported and SupportedDialects, and Acquire
// takes it through the engine's service on a database session of its own, which
// the release gives the lock back on.
func TestServices_SessionLock(t *testing.T) {
	c := qt.New(t)
	c.Assert(Supported("sqlite"), qt.IsFalse)
	lock := &sessionLock{}
	lockSQLiteWith(c, dblockext.Services{Session: lock})

	c.Assert(Supported("sqlite"), qt.IsTrue)
	c.Assert(Supported(" SQLITE3 "), qt.IsTrue)
	c.Assert(SupportedDialects(), qt.Contains, "sqlite")

	conn := openConnection(c, "sqlite3")
	held, err := Acquire(c.Context(), conn, " acme_lock ", 2*time.Second)
	c.Assert(err, qt.IsNil)
	c.Assert(held.Supported(), qt.IsTrue)
	c.Assert(held.Name(), qt.Equals, "acme_lock")
	c.Assert(conn.sessions.Load(), qt.Equals, int64(1))
	// The lock lives on a session of its own, which dblock watches.
	c.Assert(held.Done(), qt.IsNotNil)
	c.Assert(held.Err(), qt.IsNil)
	c.Assert(held.Release(c.Context()), qt.IsNil)

	c.Assert(lock.calls, qt.HasLen, 2)
	c.Assert(lock.calls[0].op, qt.Equals, "acquire")
	c.Assert(lock.calls[1].op, qt.Equals, "release")
	c.Assert(lock.calls[0].session, qt.IsNotNil)
	c.Assert(lock.calls[1].session, qt.Equals, lock.calls[0].session)
	c.Assert(lock.calls[0].request.Dialect, qt.Equals, "sqlite")
	c.Assert(lock.calls[0].request.Name, qt.Equals, "acme_lock")
	c.Assert(lock.calls[0].request.Timeout, qt.Equals, 2*time.Second)
	c.Assert(lock.calls[0].request.Preview, qt.IsFalse)
	c.Assert(lock.calls[0].request.Held, qt.DeepEquals,
		error(&TimeoutError{Dialect: "sqlite", Name: "acme_lock", Timeout: 2 * time.Second}))
}

// A service that answers request.Held is a timeout dblock reports, under the
// engine's name.
func TestServices_SessionLockHeldByAnotherSession(t *testing.T) {
	c := qt.New(t)
	lockSQLiteWith(c, dblockext.Services{Session: &sessionLock{held: true}})

	held, err := Acquire(c.Context(), openConnection(c, "sqlite"), "acme_lock", NoWait)

	c.Assert(err, qt.ErrorMatches, `advisory lock "acme_lock" on sqlite is held by another session`)
	c.Assert(IsTimeout(err), qt.IsTrue)
	c.Assert(held, qt.IsNil)
}

// A lock a session of the service's own holds takes no database session from
// the pool, and its loss is the lock's.
func TestServices_SeparateLock(t *testing.T) {
	c := qt.New(t)
	lock := &separateLock{hold: &hold{lostCh: make(chan struct{})}}
	lockSQLiteWith(c, dblockext.Services{Separate: lock})
	conn := openConnection(c, "sqlite")

	held, err := Acquire(c.Context(), conn, "acme_lock", 0)

	c.Assert(err, qt.IsNil)
	c.Assert(held.Supported(), qt.IsTrue)
	c.Assert(conn.sessions.Load(), qt.Equals, int64(0))
	c.Assert(lock.requests, qt.HasLen, 1)
	c.Assert(lock.requests[0].Dialect, qt.Equals, "sqlite")
	c.Assert(lock.requests[0].Timeout, qt.Equals, time.Duration(0))
	c.Assert(held.Err(), qt.IsNil)

	lock.hold.lose()

	c.Assert(held.Err(), qt.ErrorMatches, `advisory lock "acme_lock" on sqlite was lost while it was held: .*`)
	c.Assert(IsLost(held.Err()), qt.IsTrue)
	c.Assert(held.Release(c.Context()), qt.IsNil)
	c.Assert(lock.hold.releases.Load(), qt.Equals, int64(1))
}

// A lock a commit releases is taken on a session of its own, never on the
// session the callback runs on, so that a commit the callback makes, such as
// the one each Oracle DDL statement makes, does not give the lock back. A
// preview takes it the same way.
func TestServices_ALockACommitReleasesTakesASessionOfItsOwn(t *testing.T) {
	c := qt.New(t)
	lock := &sessionLock{}
	lockSQLiteWith(c, dblockext.Services{Session: lock, ReleasedByCommit: true})
	conn, err := dbschema.ConnectToDatabase(c.Context(), "sqlite://"+filepath.Join(c.TempDir(), "commit.db"))
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { _ = conn.Close() })

	tests := []struct {
		name        string
		with        func(context.Context, *dbschema.DatabaseConnection, string, time.Duration, func(*dbschema.DatabaseConnection, *Lock) error) (error, error)
		wantPreview bool
	}{
		{name: "a run that writes", with: WithLockSession},
		{name: "a preview", with: WithPreviewLockSession, wantPreview: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			before := lock.count()
			var pinned *dbschema.DatabaseConnection

			runErr, releaseErr := test.with(c.Context(), conn, "commit_lock", time.Second,
				func(session *dbschema.DatabaseConnection, held *Lock) error {
					pinned = session
					c.Assert(held.Supported(), qt.IsTrue)
					return nil
				})

			c.Assert(runErr, qt.IsNil)
			c.Assert(releaseErr, qt.IsNil)
			calls := lock.since(before)
			c.Assert(calls, qt.HasLen, 2)
			c.Assert(pinned, qt.IsNotNil)
			c.Assert(calls[0].session, qt.Not(qt.Equals), dblockext.Session(pinned))
			_, ownSession := calls[0].session.(dblockext.SQLSession)
			c.Assert(ownSession, qt.IsTrue)
			c.Assert(calls[1].session, qt.Equals, calls[0].session)
			c.Assert(calls[0].request.Preview, qt.Equals, test.wantPreview)
		})
	}
}

// AcquireInSchema hands the service the schema a lock table belongs in, and
// Acquire hands it none, which is the session's current schema.
func TestServices_SessionLockInASchema(t *testing.T) {
	c := qt.New(t)
	lock := &sessionLock{}
	lockSQLiteWith(c, dblockext.Services{Session: lock})
	conn := openConnection(c, "sqlite")

	inSchema, err := AcquireInSchema(c.Context(), conn, "acme_lock", "acme_revisions", time.Second)
	c.Assert(err, qt.IsNil)
	c.Assert(inSchema.Release(c.Context()), qt.IsNil)
	plain, err := Acquire(c.Context(), conn, "acme_lock", time.Second)
	c.Assert(err, qt.IsNil)
	c.Assert(plain.Release(c.Context()), qt.IsNil)

	calls := lock.since(0)
	c.Assert(calls, qt.HasLen, 4)
	c.Assert(calls[0].request.Schema, qt.Equals, "acme_revisions")
	c.Assert(calls[1].request.Schema, qt.Equals, "acme_revisions")
	c.Assert(calls[2].request.Schema, qt.Equals, "")
}
