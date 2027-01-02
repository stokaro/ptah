// Package sessions opens the connections of a workload on the engines one runs
// on. migration/dbtest looks an engine up here before a run and refuses every
// other one by name.
package sessions

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/sqlrunner"
	"ptah.run/migration/internal/workload"
	"ptah.run/migration/internal/workload/mysqlworkload"
	"ptah.run/migration/internal/workload/pgworkload"
)

// registration is what an engine package offers, with the canonical dialect it
// states.
type registration struct {
	dialect string
	// settle ends a transaction an entry left open on a session.
	settle func(ctx context.Context, session *sql.Conn) error
	// identify returns the number the server gives a session and the function
	// that ends the session on the server after a statement was cut off. It
	// runs before the session sends its first statement. end may use other, a
	// connection to the same database, and returns once the server has the
	// request or has ended the session.
	identify func(ctx context.Context, session *sql.Conn) (id int, end endSession, err error)
}

type endSession = func(ctx context.Context, other *dbschema.DatabaseConnection) error

// endLimit bounds how long the end of a session that was cut off may take, from
// the moment its statement was. pgx stops waiting for the server 15 seconds after
// that moment and then looks as if the server had answered, so the limit is below.
const endLimit = 10 * time.Second

// registered holds one entry per engine package. A new engine adds its entry
// here and names no dialect anywhere else.
var registered = []registration{
	{dialect: mysqlworkload.Dialect, settle: mysqlworkload.Settle, identify: mysqlworkload.Identify},
	{dialect: pgworkload.Dialect, settle: pgworkload.Settle, identify: pgworkload.Identify},
}

func lookup(dialect string) (registration, bool) {
	name := platform.NormalizeDialect(dialect)
	for _, entry := range registered {
		if name != "" && entry.dialect == name {
			return entry, true
		}
	}
	return registration{}, false
}

// Serves reports whether a workload runs on dialect, which may be spelled any
// way platform.NormalizeDialect accepts.
func Serves(dialect string) bool {
	_, found := lookup(dialect)
	return found
}

// Dialects lists the engines a workload runs on.
func Dialects() []string {
	names := make([]string, 0, len(registered))
	for _, entry := range registered {
		names = append(names, entry.dialect)
	}
	return names
}

// Pool opens the sessions of one workload from a connection of its own, so they
// share nothing with the connection the test case runs on.
type Pool struct {
	conn   *dbschema.DatabaseConnection
	engine registration
	// entries holds the SQL statements of each entry, by the entry's text.
	entries map[string][]string

	mu sync.Mutex
	// opened holds the server's number of every session the pool opened.
	opened map[int]bool

	// ending is held while a session is ended. left are the numbers of the
	// sessions that could not be, and endErr is the last reason.
	ending sync.Mutex
	left   []string
	endErr error
}

// Connect connects to the database url names, to send the given entries. split
// returns the SQL statements of an entry in the dialect of the server, because a
// driver can refuse a text of several. An entry without one is an error. So is a
// server of an engine a workload does not run on, as an [UnservedError].
func Connect(ctx context.Context, url string, split func(entry, dialect string) []string, entries ...string) (*Pool, error) {
	conn, err := dbschema.ConnectToDatabase(ctx, url)
	if err != nil {
		return nil, err
	}
	engine, found := lookup(conn.Info().Dialect)
	if !found {
		return nil, errors.Join(&UnservedError{Dialect: conn.Info().Dialect}, conn.Close())
	}
	pool := &Pool{
		conn: conn, engine: engine, entries: make(map[string][]string, len(entries)), opened: make(map[int]bool),
	}
	for i, entry := range entries {
		statements := split(entry, conn.Info().Dialect)
		if len(statements) == 0 {
			return nil, errors.Join(fmt.Errorf("statement %d holds no SQL", i+1), conn.Close())
		}
		pool.entries[entry] = statements
	}
	return pool, nil
}

// UnservedError names the engine of a server a workload does not run on.
type UnservedError struct{ Dialect string }

func (e *UnservedError) Error() string { return "a workload does not run on " + e.Dialect }

// Open opens one session. It is the Open of [workload.Options].
func (p *Pool) Open(ctx context.Context) (workload.Session, error) {
	conn, err := p.conn.Conn(ctx)
	if err != nil {
		return nil, err
	}
	id, end, err := p.engine.identify(ctx, conn)
	if err != nil {
		return nil, errors.Join(err, sqlrunner.Discard(conn, "workload connection"))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.opened[id] = true
	return &session{conn: conn, pool: p, id: id, end: end}, nil
}

// Opened reports whether the pool opened the session the server numbers id,
// whether or not it is still open.
func (p *Pool) Opened(id int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.opened[id]
}

// end ends on the server a session whose statement was cut off at cutAt. The
// sessions end one after another, so that they share one more connection to the
// server. All of them are cut off at one time, so a server that stopped answering
// holds the last of them no longer than the first.
func (p *Pool) end(s *session, cutAt time.Time) {
	p.ending.Lock()
	defer p.ending.Unlock()
	ctx, cancel := context.WithDeadline(context.Background(), cutAt.Add(endLimit))
	defer cancel()
	if err := s.end(ctx, p.conn); err != nil {
		p.left, p.endErr = append(p.left, strconv.Itoa(s.id)), err
	}
}

// Close closes the connection the sessions were opened from. Every session is
// closed before it. Its error names the sessions that could not be ended.
func (p *Pool) Close() error {
	p.ending.Lock()
	defer p.ending.Unlock()
	var endErr, closeErr error
	if p.endErr != nil {
		endErr = fmt.Errorf("the server can still run the last statement of workload session(s) %s and hold its locks, "+
			"because ending them failed: %w", strings.Join(p.left, ", "), p.endErr)
	}
	if err := p.conn.Close(); err != nil {
		closeErr = fmt.Errorf("close the workload's database connection: %w", err)
	}
	return errors.Join(endErr, closeErr)
}

type session struct {
	conn *sql.Conn
	pool *Pool
	// id and end are what the engine's identify returned.
	id  int
	end endSession
	// cutAt is when a statement ended with its context, and zero before that.
	cutAt time.Time
}

// Execute sends the statements of the entry one after another and reads each
// result to its end. It sends text, without a prepared statement, and stops at
// the first error.
func (s *session) Execute(ctx context.Context, entry string) error {
	for _, statement := range s.pool.entries[entry] {
		if _, err := s.conn.ExecContext(ctx, statement); err != nil {
			if ctx.Err() != nil {
				s.cutAt = time.Now()
			}
			return err
		}
	}
	return nil
}

func (s *session) Settle(ctx context.Context) error { return s.pool.engine.settle(ctx, s.conn) }

// Close ends the connection rather than returning it to the pool, so the server
// has dropped it before the case's database is removed. The server does not
// notice the end of a connection while it runs a statement, so a session that
// was cut off is ended there too. That happens here and not in [Pool.Close], which
// the step beside the workload can delay past the time pgx waits.
func (s *session) Close() error {
	err := sqlrunner.Discard(s.conn, "workload connection")
	if !s.cutAt.IsZero() {
		s.pool.end(s, s.cutAt)
	}
	return err
}
