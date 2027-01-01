package clickhousereadfailure

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
)

// explained is an error with the cause of the read failure it reports named.
type explained struct {
	err  error
	hint string
}

func (e *explained) Error() string { return e.err.Error() + "; " + e.hint }

func (e *explained) Unwrap() error { return e.err }

// Explain returns err with the limit that stopped the read named, where a
// limit of the session's settings raised it: a time limit, or another limit
// [Hint] names. Any other error, nil, and an error that already names its
// cause it returns unchanged, so a read of a connection [Connector] opens
// names its limit once, whatever its caller adds. The text is err's, then
// "; ", then the hint.
func Explain(err error, origin Origin) error {
	return explain(err, origin, "the read")
}

// explain is [Explain] for what stopped names, a read or a statement.
func explain(err error, origin Origin, stopped string) error {
	// Every row a read returns passes here with nil, and errors.As moves
	// exception to the heap where it is declared, so a row is read without an
	// allocation only when nil returns first.
	if err == nil {
		return nil
	}
	var exception *clickhousedriver.Exception
	if !errors.As(err, &exception) || alreadyExplained(err) {
		return err
	}
	hint, ok := limitHint(exception, origin, stopped)
	if !ok {
		return err
	}
	return &explained{err: err, hint: hint}
}

// Annotate returns err with [Hint] named, for a read whose every failure is
// the session's settings', such as the first read of a connection, and err
// unchanged where it already names its cause. Nil stays nil.
func Annotate(err error, origin Origin) error {
	if err == nil || alreadyExplained(err) {
		return err
	}
	return &explained{err: err, hint: Hint(err, origin)}
}

func alreadyExplained(err error) bool {
	var named *explained
	return errors.As(err, &named)
}

// driverConn is what a connection clickhouse-go's database/sql driver opens
// implements. [Connector] forwards each method, so database/sql sees the
// connection it would see without it.
type driverConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.NamedValueChecker
}

// driverStmt is what a statement such a connection prepares implements: an
// INSERT whose rows clickhouse-go sends as one block when the transaction
// that prepared it commits.
type driverStmt interface {
	driver.Stmt
	driver.StmtExecContext
}

// driverRows is what the rows of such a connection implement.
type driverRows interface {
	driver.Rows
	driver.RowsColumnTypeScanType
	driver.RowsColumnTypeDatabaseTypeName
	driver.RowsColumnTypeNullable
	driver.RowsColumnTypePrecisionScale
	driver.RowsNextResultSet
}

// connector opens dsn on a driver and explains the reads of each connection.
type connector struct {
	driver driver.Driver
	dsn    string
	origin Origin
}

// Connector returns a connector that opens dsn on d, clickhouse-go's
// database/sql driver, and passes every failure of a read through [Explain]
// with origin: the query, each row it returns and the end of its rows. A
// statement run without rows, such as the write of a revision, names its
// limit the same way, as a limit that stopped the statement: on 24.10,
// max_memory_usage=1 lets the reads of a checkpoint's dev database pass and
// fails the INSERT of its first revision with code 241, whose message names
// no setting. So do a prepared statement, the rows it is given, and the
// commit of its transaction, which sends them. A connection that lacks a
// method clickhouse-go's connection has is refused, since forwarding it would
// change what database/sql does with the connection; a connection with a
// method the wrapper does not forward hides it, and a live test compares the
// two sets.
func Connector(d driver.Driver, dsn string, origin Origin) driver.Connector {
	return &connector{driver: d, dsn: dsn, origin: origin}
}

// Connect opens a connection the way database/sql opens one of a driver
// with no connector of its own: [driver.Driver.Open] with the DSN.
func (c *connector) Connect(context.Context) (driver.Conn, error) {
	opened, err := c.driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	conn, ok := opened.(driverConn)
	if !ok {
		_ = opened.Close()
		return nil, fmt.Errorf("the clickhouse driver's connection %T lacks a method of clickhouse-go's", opened)
	}
	return &explainingConn{driverConn: conn, origin: c.origin}, nil
}

// Driver returns the driver the connector opens connections on.
func (c *connector) Driver() driver.Driver { return c.driver }

// explainingConn is a connection whose reads name the limit that stops them.
type explainingConn struct {
	driverConn
	origin Origin
	// prepared is the text of the last statement the connection prepared, whose
	// rows the commit of its transaction sends.
	prepared string
}

// QueryContext runs the read and explains its failure, and returns rows
// whose failures are explained too.
func (c *explainingConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	rows, err := c.driverConn.QueryContext(ctx, query, args)
	origin := c.origin.running(query)
	if err != nil {
		return nil, Explain(err, origin)
	}
	full, ok := rows.(driverRows)
	if !ok {
		// Wrapping rows that lack a column-type method would hide it from
		// database/sql and change how a row scans, so they pass as they are.
		return rows, nil
	}
	return &explainingRows{driverRows: full, origin: origin}, nil
}

// ExecContext runs the statement and names the limit that stops it.
func (c *explainingConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	result, err := c.driverConn.ExecContext(ctx, query, args)
	if err != nil {
		return nil, explain(err, c.origin.running(query), "the statement")
	}
	return result, nil
}

// PrepareContext prepares the statement, which clickhouse-go sends to the
// server, and names the limit that stops it.
func (c *explainingConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	c.prepared = query
	stmt, err := c.driverConn.PrepareContext(ctx, query)
	origin := c.origin.running(query)
	if err != nil {
		return nil, explain(err, origin, "the statement")
	}
	full, ok := stmt.(driverStmt)
	if !ok {
		// As with rows: a wrapper would show database/sql a method the
		// statement lacks.
		return stmt, nil
	}
	return &explainingStmt{driverStmt: full, origin: origin}, nil
}

// Prepare is [explainingConn.PrepareContext] without a context. database/sql
// calls PrepareContext, so Prepare is for a caller of the raw connection.
func (c *explainingConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// BeginTx begins a transaction whose commit names the limit that stops it.
func (c *explainingConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.driverConn.BeginTx(ctx, opts)
	if err != nil {
		return nil, explain(err, c.origin, "the statement")
	}
	c.prepared = ""
	return &explainingTx{Tx: tx, conn: c}, nil
}

// Begin is [explainingConn.BeginTx] with default options, for a caller of the
// raw connection: database/sql calls BeginTx, and clickhouse-go's Begin is its
// BeginTx, which reads no option.
func (c *explainingConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// explainingTx is a transaction whose commit names the limit that stops it.
// database/sql looks for no optional interface on a transaction.
type explainingTx struct {
	driver.Tx
	conn *explainingConn
}

// Commit commits the transaction. clickhouse-go sends the rows of the
// statement the transaction prepared here, so a limit can stop it.
func (t *explainingTx) Commit() error {
	return explain(t.Tx.Commit(), t.conn.origin.running(t.conn.prepared), "the statement")
}

// explainingStmt is a prepared statement whose failures name the limit that
// stops them.
type explainingStmt struct {
	driverStmt
	origin Origin
}

// ExecContext gives the statement a row and names the limit that stops it.
func (s *explainingStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	result, err := s.driverStmt.ExecContext(ctx, args)
	if err != nil {
		return nil, explain(err, s.origin, "the statement")
	}
	return result, nil
}

// Close closes the statement and names the limit that stops it.
func (s *explainingStmt) Close() error {
	return explain(s.driverStmt.Close(), s.origin, "the statement")
}

// explainingRows are rows whose failures name the limit that stops them.
type explainingRows struct {
	driverRows
	origin Origin
}

// Next reads the next row. [io.EOF], which ends the rows, is not a server
// exception and passes unchanged.
func (r *explainingRows) Next(dest []driver.Value) error {
	return Explain(r.driverRows.Next(dest), r.origin)
}

// Close closes the rows and explains a failure the server reports at their
// end.
func (r *explainingRows) Close() error {
	return Explain(r.driverRows.Close(), r.origin)
}
