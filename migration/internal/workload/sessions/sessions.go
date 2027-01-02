// Package sessions opens the connections of a workload on the engines one runs
// on. migration/dbtest looks an engine up here before a run and refuses every
// other one by name.
package sessions

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/sqlrunner"
	"ptah.run/migration/internal/workload"
	"ptah.run/migration/internal/workload/mysqlworkload"
	"ptah.run/migration/internal/workload/pgworkload"
)

// settle ends a transaction an entry left open on a session.
type settle func(ctx context.Context, session *sql.Conn) error

// registration pairs an engine with the canonical dialect its package states.
type registration struct {
	dialect string
	settle  settle
}

// registered holds one entry per engine package. A new engine adds its entry
// here and names no dialect anywhere else.
var registered = []registration{
	{dialect: mysqlworkload.Dialect, settle: mysqlworkload.Settle},
	{dialect: pgworkload.Dialect, settle: pgworkload.Settle},
}

func lookup(dialect string) (settle, bool) {
	name := platform.NormalizeDialect(dialect)
	for _, entry := range registered {
		if name != "" && entry.dialect == name {
			return entry.settle, true
		}
	}
	return nil, false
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
	settle settle
	// entries holds the SQL statements of each entry, by the entry's text.
	entries map[string][]string
}

// Connect connects to the database url names, to send the given entries. An
// entry holds one SQL statement or several, and one that holds none is an
// error. So is a server of an engine a workload does not run on, as an
// [UnservedError].
func Connect(ctx context.Context, url string, entries ...string) (*Pool, error) {
	conn, err := dbschema.ConnectToDatabase(ctx, url)
	if err != nil {
		return nil, err
	}
	settle, found := lookup(conn.Info().Dialect)
	if !found {
		return nil, errors.Join(&UnservedError{Dialect: conn.Info().Dialect}, conn.Close())
	}
	pool := &Pool{conn: conn, settle: settle, entries: make(map[string][]string, len(entries))}
	for i, entry := range entries {
		// Split as an exec step is, because a driver can refuse a text of
		// several statements.
		statements := sqlutil.SplitStatementsWithoutCommentsForDialect(entry, conn.Info().Dialect)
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
	return &session{conn: conn, pool: p}, nil
}

// Close closes the connection the sessions were opened from.
func (p *Pool) Close() error {
	if err := p.conn.Close(); err != nil {
		return fmt.Errorf("close the workload's database connection: %w", err)
	}
	return nil
}

type session struct {
	conn *sql.Conn
	pool *Pool
}

// Execute sends the statements of the entry one after another and reads each
// result to its end. It sends text, without a prepared statement, and stops at
// the first error.
func (s *session) Execute(ctx context.Context, entry string) error {
	for _, statement := range s.pool.entries[entry] {
		if _, err := s.conn.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func (s *session) Settle(ctx context.Context) error { return s.pool.settle(ctx, s.conn) }

// Close ends the connection rather than returning it to the pool, so the server
// has dropped it before the case's database is removed.
func (s *session) Close() error { return sqlrunner.Discard(s.conn, "workload connection") }
