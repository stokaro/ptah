// Package dbtest provides an in-memory database/sql driver whose query and
// exec behavior is scripted per test, so dialect readers and writers can be
// tested without a live database. Like a server, it refuses a query whose ?
// placeholders and arguments differ in number.
package dbtest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
)

type QueryResult struct {
	Columns []string
	Rows    [][]driver.Value

	// TerminalErr is delivered INSTEAD of the end of the result set, after
	// every row in Rows has been handed over. It is what a connection dropping
	// mid-stream looks like to a reader: database/sql reports it through
	// [database/sql.Rows.Err] and not through Scan, so a reader that only
	// checks Scan sees the rows that did arrive and no error at all.
	//
	// Leave it nil for an ordinary result. It must not be [driver.ErrBadConn],
	// which database/sql intercepts and retries the whole query on rather than
	// surfacing.
	TerminalErr error
}

type QueryHandler func(query string, args []driver.NamedValue) (QueryResult, error)

type ExecHandler func(query string, args []driver.NamedValue) (driver.Result, error)

// ExecContextHandler is an [ExecHandler] that also receives the context the
// caller passed, so a test can block until that context ends and see which
// context a statement ran under.
type ExecContextHandler func(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error)

// ConnectHandler answers each new connection the pool opens: attempt counts
// the attempts before this one, refused ones included, and a non-nil error
// refuses the connection the way a server refusing a session does.
type ConnectHandler func(attempt int) error

type DB struct {
	SQL        *sql.DB
	prepared   *preparedLog
	queryCount *atomic.Int64
	execCount  *atomic.Int64
	beginCount *atomic.Int64
	commits    *atomic.Int64
	rollbacks  *atomic.Int64
}

func Open(t interface{ Cleanup(func()) }, handler QueryHandler) *DB {
	return OpenWithExec(t, handler, nil)
}

// OpenWithConnect is [Open] with each new connection answered by connect
// first.
func OpenWithConnect(t interface{ Cleanup(func()) }, handler QueryHandler, connect ConnectHandler) *DB {
	return open(t, handler, nil, connect)
}

func OpenWithExec(t interface{ Cleanup(func()) }, queryHandler QueryHandler, execHandler ExecHandler) *DB {
	if execHandler == nil {
		return OpenWithExecContext(t, queryHandler, nil)
	}
	return OpenWithExecContext(t, queryHandler,
		func(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
			return execHandler(query, args)
		},
	)
}

// OpenWithExecContext is [OpenWithExec] with an exec handler that receives the
// statement's context.
func OpenWithExecContext(
	t interface{ Cleanup(func()) },
	queryHandler QueryHandler,
	execHandler ExecContextHandler,
) *DB {
	return open(t, queryHandler, execHandler, nil)
}

// ErrStatementWhileRowsOpen is the error a database [OpenOneConnection]
// opened returns for a statement sent while a result set it returned is
// still open.
var ErrStatementWhileRowsOpen = errors.New("dbtest: a statement arrived on the one connection while a result set it returned was still open")

// OpenOneConnection is [Open] for a caller that runs on one connection, as a
// reader over a pinned connection does: a query, an exec or a transaction
// begun while a result set from an earlier query is still open fails with
// [ErrStatementWhileRowsOpen]. A pool would open a second connection for it
// and hide the defect. On a real connection the driver refuses such a
// statement, and when it reports [driver.ErrBadConn], database/sql closes the
// connection and then waits forever for the open result set to release it.
// The error here is not ErrBadConn, so the caller sees it at once.
func OpenOneConnection(t interface{ Cleanup(func()) }, handler QueryHandler) *DB {
	return openWith(t, handler, nil, nil, new(openResults))
}

// OpenOneConnectionWithExec is [OpenOneConnection] with an exec handler, as
// [OpenWithExec] is [Open] with one.
func OpenOneConnectionWithExec(t interface{ Cleanup(func()) }, queryHandler QueryHandler, execHandler ExecHandler) *DB {
	var withContext ExecContextHandler
	if execHandler != nil {
		withContext = func(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
			return execHandler(query, args)
		}
	}
	return openWith(t, queryHandler, withContext, nil, new(openResults))
}

// openResults counts the result sets a one-connection database has handed
// out and not yet seen closed.
type openResults struct {
	count atomic.Int64
}

// refuse returns [ErrStatementWhileRowsOpen] while a result set is open. A
// nil openResults refuses nothing.
func (o *openResults) refuse() error {
	if o == nil || o.count.Load() == 0 {
		return nil
	}
	return ErrStatementWhileRowsOpen
}

// opened records a result set handed out and returns what closes it, once.
func (o *openResults) opened() func() {
	if o == nil {
		return func() {}
	}
	o.count.Add(1)
	return sync.OnceFunc(func() { o.count.Add(-1) })
}

// open registers a driver answering with the handlers and opens a pool on it.
func open(t interface{ Cleanup(func()) }, queryHandler QueryHandler, execHandler ExecContextHandler, connect ConnectHandler) *DB {
	return openWith(t, queryHandler, execHandler, connect, nil)
}

// openWith is [open] with results, which a one-connection database shares
// across the connections of its pool, so that a second connection opened for a
// statement meets the result set the first one holds open.
func openWith(
	t interface{ Cleanup(func()) },
	queryHandler QueryHandler,
	execHandler ExecContextHandler,
	connect ConnectHandler,
	results *openResults,
) *DB {
	name := "ptah_dbtest_" + strconv.FormatInt(driverID.Add(1), 10)
	queryCount := new(atomic.Int64)
	execCount := new(atomic.Int64)
	beginCount := new(atomic.Int64)
	commits := new(atomic.Int64)
	rollbacks := new(atomic.Int64)
	prepared := new(preparedLog)
	sql.Register(name, &countingDriver{
		results:      results,
		connect:      connect,
		prepared:     prepared,
		queryHandler: queryHandler,
		execHandler:  execHandler,
		queryCount:   queryCount,
		execCount:    execCount,
		beginCount:   beginCount,
		commits:      commits,
		rollbacks:    rollbacks,
	})
	db, err := sql.Open(name, "")
	if err != nil {
		panic(err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	return &DB{
		SQL:        db,
		prepared:   prepared,
		queryCount: queryCount,
		execCount:  execCount,
		beginCount: beginCount,
		commits:    commits,
		rollbacks:  rollbacks,
	}
}

// Prepared is every statement a caller prepared, in the order it prepared
// them. A statement run without a prepare is in the exec or query handler's
// log and not here.
func (db *DB) Prepared() []string {
	return db.prepared.all()
}

// preparedLog is the statements a [DB] prepared, shared by its connections.
type preparedLog struct {
	mu         sync.Mutex
	statements []string
}

func (l *preparedLog) add(statement string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.statements = append(l.statements, statement)
}

func (l *preparedLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.statements...)
}

func (db *DB) QueryCount() int {
	return int(db.queryCount.Load())
}

func (db *DB) ExecCount() int {
	return int(db.execCount.Load())
}

func (db *DB) BeginCount() int {
	return int(db.beginCount.Load())
}

func (db *DB) CommitCount() int {
	return int(db.commits.Load())
}

func (db *DB) RollbackCount() int {
	return int(db.rollbacks.Load())
}

var driverID atomic.Int64

type countingDriver struct {
	results      *openResults
	connect      ConnectHandler
	attempts     atomic.Int64
	prepared     *preparedLog
	queryHandler QueryHandler
	execHandler  ExecContextHandler
	queryCount   *atomic.Int64
	execCount    *atomic.Int64
	beginCount   *atomic.Int64
	commits      *atomic.Int64
	rollbacks    *atomic.Int64
}

func (d *countingDriver) Open(_ string) (driver.Conn, error) {
	attempt := int(d.attempts.Add(1) - 1)
	if d.connect != nil {
		if err := d.connect(attempt); err != nil {
			return nil, err
		}
	}
	return &countingConn{
		results:      d.results,
		prepared:     d.prepared,
		queryHandler: d.queryHandler,
		execHandler:  d.execHandler,
		queryCount:   d.queryCount,
		execCount:    d.execCount,
		beginCount:   d.beginCount,
		commits:      d.commits,
		rollbacks:    d.rollbacks,
	}, nil
}

type countingConn struct {
	results      *openResults
	prepared     *preparedLog
	queryHandler QueryHandler
	execHandler  ExecContextHandler
	queryCount   *atomic.Int64
	execCount    *atomic.Int64
	beginCount   *atomic.Int64
	commits      *atomic.Int64
	rollbacks    *atomic.Int64
}

// Prepare answers a statement that runs through the scripted handlers, as
// the query or exec it would be without the prepare, so a caller that
// prepares each statement before it runs it meets the same script.
func (c *countingConn) Prepare(query string) (driver.Stmt, error) {
	c.prepared.add(query)
	return &stmt{conn: c, query: query}, nil
}

func (c *countingConn) Close() error {
	return nil
}

func (c *countingConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *countingConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	if err := c.results.refuse(); err != nil {
		return nil, err
	}
	c.beginCount.Add(1)
	return &tx{commits: c.commits, rollbacks: c.rollbacks}, nil
}

func (c *countingConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.queryCount.Add(1)
	if err := c.results.refuse(); err != nil {
		return nil, err
	}
	if err := checkBinds(query, args); err != nil {
		return nil, err
	}
	if c.queryHandler == nil {
		return nil, fmt.Errorf("queries are not supported")
	}
	result, err := c.queryHandler(query, args)
	if err != nil {
		return nil, err
	}
	return &rows{columns: result.Columns, rows: result.Rows, terminalErr: result.TerminalErr, closed: c.results.opened()}, nil
}

func (c *countingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.execCount.Add(1)
	if err := c.results.refuse(); err != nil {
		return nil, err
	}
	if err := checkBinds(query, args); err != nil {
		return nil, err
	}
	if c.execHandler == nil {
		return driver.RowsAffected(0), nil
	}
	return c.execHandler(ctx, query, args)
}

type tx struct {
	commits   *atomic.Int64
	rollbacks *atomic.Int64
}

func (tx *tx) Commit() error {
	tx.commits.Add(1)
	return nil
}

func (tx *tx) Rollback() error {
	tx.rollbacks.Add(1)
	return nil
}

// stmt is a prepared statement of [countingConn]: running it runs its query
// through the connection.
type stmt struct {
	conn  *countingConn
	query string
}

func (s *stmt) Close() error { return nil }

// NumInput is -1, so database/sql passes every argument through; the
// connection compares them with the query's ? placeholders itself
// ([checkBinds]).
func (s *stmt) NumInput() int { return -1 }

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), namedValues(args))
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), namedValues(args))
}

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

// namedValues is args in the shape the context methods take.
func namedValues(args []driver.Value) []driver.NamedValue {
	named := make([]driver.NamedValue, len(args))
	for i, arg := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: arg}
	}
	return named
}

var _ driver.StmtExecContext = (*stmt)(nil)
var _ driver.StmtQueryContext = (*stmt)(nil)

var _ driver.ConnBeginTx = (*countingConn)(nil)
var _ driver.ExecerContext = (*countingConn)(nil)
var _ driver.QueryerContext = (*countingConn)(nil)

type rows struct {
	columns     []string
	rows        [][]driver.Value
	index       int
	terminalErr error
	// closed records the close with the database's open result sets.
	closed func()
}

func (r *rows) Columns() []string {
	return r.columns
}

func (r *rows) Close() error {
	r.closed()
	return nil
}

func (r *rows) Next(dest []driver.Value) error {
	if r.index >= len(r.rows) {
		if r.terminalErr != nil {
			return r.terminalErr
		}
		return io.EOF
	}
	copy(dest, r.rows[r.index])
	r.index++
	return nil
}
