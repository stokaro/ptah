package providerhost

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"ptah.run/core/platform/descriptor"
	"ptah.run/dbschema"
	"ptah.run/internal/providerhost/statementargs"
	"ptah.run/internal/providerpage"
	protocol "ptah.run/provider-sdk/protocol/experimental"
	"ptah.run/provider-sdk/provider"
)

// A provider runs the statements the operator wrote, such as a check, a test
// assertion or a script step, through sessions.statements (ADR 0038). The host
// reaches them through database/sql, so the callers keep reading *sql.Rows,
// *sql.Tx and sql.Result. Only those callers take this handle: the
// connection's general QueryContext and ExecContext keep refusing a provider's
// engine, so SQL the host composes for its own engines cannot reach one.

// The session serves the statement handle the dbschema connection asks for.
var _ dbschema.OperatorStatementProvider = (*session)(nil)

// statementPageRows bounds the rows of each page the host asks for.
const statementPageRows = 1000

// StatementFailure is a statement the engine refused, with the server's
// message for it and its code. The message is the server's words, which a
// test assertion may match.
type StatementFailure struct {
	Message string
	Code    string
}

// Error returns the server's message.
func (e *StatementFailure) Error() string { return e.Message }

// OperatorStatements returns a database/sql handle over the session's
// statement service. The handle has one connection, bound to this session,
// and closing it leaves the session open. A read-only handle runs no
// transaction.
func (s *session) OperatorStatements(readOnly bool) (*sql.DB, error) {
	if s.closed.Load() {
		return nil, fmt.Errorf("provider session is closed")
	}
	if !s.target.negotiated(provider.StatementsFeature) {
		return nil, unsupported("statements the operator wrote")
	}
	db := sql.OpenDB(statementConnector{session: s, readOnly: readOnly})
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db, nil
}

type statementConnector struct {
	session  *session
	readOnly bool
}

func (c statementConnector) Connect(context.Context) (driver.Conn, error) {
	return &statementConn{session: c.session, readOnly: c.readOnly}, nil
}

func (statementConnector) Driver() driver.Driver { return statementDriver{} }

// statementDriver opens nothing by name: a handle exists only through the
// session it runs on.
type statementDriver struct{}

func (statementDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("a provider statement handle opens only through its session")
}

// statementConn runs each statement on the session, in the transaction it
// began when there is one.
type statementConn struct {
	session  *session
	readOnly bool
	tx       *transaction
}

func (c *statementConn) Prepare(query string) (driver.Stmt, error) {
	return &statementStmt{conn: c, query: query}, nil
}

func (c *statementConn) Close() error { return nil }

func (c *statementConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx opens a provider transaction. The provider establishes the requested
// isolation or refuses it; a read-only transaction has no counterpart, and a
// read-only handle opens none.
func (c *statementConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.readOnly || opts.ReadOnly {
		return nil, unsupported("a read-only transaction for statements the operator wrote")
	}
	if c.tx != nil {
		return nil, fmt.Errorf("a provider statement transaction is already open")
	}
	isolation := protocol.TransactionIsolation_DEFAULT
	switch sql.IsolationLevel(opts.Isolation) {
	case sql.LevelDefault:
	case sql.LevelSerializable:
		isolation = protocol.TransactionIsolation_SERIALIZABLE
	default:
		return nil, unsupported(fmt.Sprintf("the %s isolation level", sql.IsolationLevel(opts.Isolation)))
	}
	tx, err := c.session.beginProviderTransaction(ctx, isolation)
	if err != nil {
		return nil, err
	}
	c.tx = tx
	return statementTx{conn: c}, nil
}

type statementTx struct{ conn *statementConn }

type statementForm uint8

const (
	statementRowsForm statementForm = iota
	statementEffectForm
)

// Commit commits the transaction. database/sql counts a transaction as
// finished whatever Commit answers, and its Rollback then reaches no driver.
// So a commit that was refused before it was sent is rolled back here, which
// frees the provider's transaction and its locks. A commit that was sent
// keeps its outcome, an unknown one included.
func (t statementTx) Commit() error {
	tx := t.conn.tx
	t.conn.tx = nil
	err := tx.Commit()
	if err == nil || tx.commitSent() {
		return err
	}
	if rollback := tx.Rollback(); rollback != nil {
		return errors.Join(err, rollback)
	}
	return err
}

func (t statementTx) Rollback() error {
	tx := t.conn.tx
	t.conn.tx = nil
	return tx.Rollback()
}

func (c *statementConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	result, request, err := c.run(ctx, query, args, statementRowsForm)
	if err != nil {
		return nil, err
	}
	rows := &statementRows{ctx: ctx, conn: c, result: result, maxRows: request.GetMaxRows(), next: result.GetNextPageToken()}
	if err := rows.advance(len(result.GetRows())); err != nil {
		return nil, errors.Join(err, rows.Close())
	}
	return rows, nil
}

// ExecContext runs a statement for its effect. A statement that returned rows
// is released before the reply is handed back.
func (c *statementConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	result, _, err := c.run(ctx, query, args, statementEffectForm)
	if err != nil {
		return nil, err
	}
	if token := result.GetNextPageToken(); token != "" {
		if err := c.closeResult(ctx, token); err != nil {
			return nil, err
		}
	}
	return statementResult{rowsAffected: result.RowsAffected}, nil
}

// run sends one statement and turns any outcome but SUCCEEDED into an error:
// the server's message for FAILED, the provider's refusal for REFUSED, and an
// unknown outcome otherwise, which a transaction then cannot commit over. The
// arguments are placed before anything reaches the provider, so an argument
// the wire cannot place is refused before the statement's text is sent too.
func (c *statementConn) run(ctx context.Context, query string, args []driver.NamedValue, form statementForm) (*protocol.StatementResult, *protocol.RunStatementRequest, error) {
	if err := c.session.lockError(); err != nil {
		return nil, nil, err
	}
	request := &protocol.RunStatementRequest{SessionId: c.session.remote.GetId(), RequestId: rand.Text(), Sql: query,
		Access: protocol.RunStatementRequest_READ_WRITE, MaxRows: statementPageRows}
	if err := c.place(request, args); err != nil {
		return nil, nil, err
	}
	inputs, err := c.session.target.executionInputs(ctx, []*protocol.Unit{{ChangeId: "statement", Body: &protocol.Unit_Sql{Sql: query}}})
	if err != nil {
		return nil, nil, err
	}
	if len(inputs) != 0 {
		if form != statementEffectForm || c.readOnly || len(args) != 0 {
			return nil, nil, unsupported("sensitive inputs for result-bearing, read-only, or parameterized statements")
		}
		return c.executeInputStatement(ctx, query)
	}
	if c.readOnly {
		request.Access = protocol.RunStatementRequest_READ_ONLY
	}
	if c.tx != nil {
		request.TransactionId = c.tx.id
	}
	result, err := c.session.target.host.client.RunStatement(ctx, request)
	if err == nil {
		err = statementOutcome(result)
	}
	if err != nil && c.tx != nil && errors.Is(err, provider.ErrOutcomeUnknown) {
		c.tx.mu.Lock()
		c.tx.executionErr = err
		c.tx.mu.Unlock()
	}
	if err != nil {
		return nil, nil, err
	}
	return result, request, nil
}

// A write-only statement uses the exact approvals retained by the caller's
// preparation phase. Execute checks those references before binding values;
// discovering inputs here does not authorize any environment variable.
func (c *statementConn) executeInputStatement(ctx context.Context, query string) (*protocol.StatementResult, *protocol.RunStatementRequest, error) {
	var err error
	if c.tx != nil {
		err = c.tx.ExecuteSQL(ctx, query)
	} else {
		err = c.session.ExecuteSQL(ctx, query)
	}
	if err != nil {
		return nil, nil, err
	}
	return &protocol.StatementResult{Outcome: protocol.StatementResult_SUCCEEDED}, &protocol.RunStatementRequest{}, nil
}

func statementOutcome(result *protocol.StatementResult) error {
	switch result.GetOutcome() {
	case protocol.StatementResult_SUCCEEDED:
		return nil
	case protocol.StatementResult_FAILED:
		return &StatementFailure{Message: result.GetError(), Code: result.GetErrorCode()}
	case protocol.StatementResult_REFUSED:
		return fmt.Errorf("the provider refused the statement: %s: %w", result.GetRefusal(), provider.ErrExecution)
	default:
		return fmt.Errorf("the provider cannot say whether the statement ran: %w", &provider.StatementError{Outcome: result.GetOutcome()})
	}
}

func (c *statementConn) closeResult(ctx context.Context, token string) error {
	_, err := c.session.target.host.client.CloseStatement(context.WithoutCancel(ctx), &protocol.CloseStatementRequest{
		SessionId: c.session.remote.GetId(), PageToken: token})
	return err
}

// place sets the statement's arguments at the positions the provider binds
// them in: typed when the provider negotiated typed arguments, and plain
// otherwise.
func (c *statementConn) place(request *protocol.RunStatementRequest, args []driver.NamedValue) error {
	var err error
	if c.session.target.typedArguments() {
		request.TypedArguments, err = statementargs.TypedArguments(c.session.target.placeholder(), args)
	} else {
		request.Arguments, err = statementargs.Arguments(c.session.target.placeholder(), args)
	}
	return err
}

// CheckNamedValue gives an argument its wire form while database/sql still
// holds the Go value the caller passed. Without it database/sql converts the
// argument to a driver value first, which has no width, no sign and no null of
// its own: an int32 and a uint reach the provider as int64, and a pointer as its
// target. A provider that negotiated typed arguments receives each with the
// type the caller chose; any other receives the plain form, which refuses what
// it cannot carry exactly. The argument keeps its name, which run reads to
// place it: the wire carries arguments by position alone.
func (c *statementConn) CheckNamedValue(argument *driver.NamedValue) error {
	var (
		value any
		err   error
	)
	if c.session.target.typedArguments() {
		value, err = statementargs.Typed(argument.Value)
	} else {
		value, err = statementargs.Wire(argument.Value)
	}
	if err != nil {
		return err
	}
	argument.Value = value
	return nil
}

// typedArguments reports whether the provider negotiated typed statement
// arguments. The feature is the provider's alone, since a statement names no
// engine.
func (t *target) typedArguments() bool {
	return slices.Contains(t.host.description.GetFeatures(), provider.TypedArgumentsFeature)
}

// placeholder is the placeholder style the engine declares for its query
// dialect, empty when it declares none. It says how the provider binds the
// arguments of a statement, so it decides where a named argument goes: under
// the dollar-named style the argument named pN binds $pN at position N.
func (t *target) placeholder() descriptor.Placeholder {
	return descriptor.Placeholder(t.engine.GetQueryDialect().GetPlaceholder())
}

// statementResult answers the row count only when the engine measured it, so
// a caller that asserts a count cannot read an unmeasured one as zero.
type statementResult struct{ rowsAffected *uint64 }

func (statementResult) LastInsertId() (int64, error) {
	return 0, unsupported("the ID a statement inserted")
}

func (r statementResult) RowsAffected() (int64, error) {
	if r.rowsAffected == nil {
		return 0, unsupported("a row count the engine did not measure")
	}
	if *r.rowsAffected > math.MaxInt64 {
		return 0, fmt.Errorf("the row count %d exceeds what database/sql reports", *r.rowsAffected)
	}
	return int64(*r.rowsAffected), nil
}

// statementRows reads a result page by page. Closing it before the last page
// releases the result on the provider's side.
type statementRows struct {
	ctx     context.Context
	conn    *statementConn
	result  *protocol.StatementResult
	rows    []*protocol.Row
	index   int
	maxRows uint32
	next    string
	// pages refuses a page sequence that never ends: a token that comes back,
	// and too many pages in a row without a row.
	pages   providerpage.Progress
	started bool
	once    sync.Once
	err     error
}

func (r *statementRows) Columns() []string {
	names := make([]string, len(r.result.GetColumns()))
	for i, column := range r.result.GetColumns() {
		names[i] = column.GetName()
	}
	return names
}

// ColumnTypeDatabaseTypeName is the engine type the provider reported.
func (r *statementRows) ColumnTypeDatabaseTypeName(index int) string {
	return strings.ToUpper(r.result.GetColumns()[index].GetType())
}

func (r *statementRows) Close() error {
	r.once.Do(func() {
		if r.next != "" {
			r.err = r.conn.closeResult(r.ctx, r.next)
			r.next = ""
		}
	})
	return r.err
}

// advance checks the page of rows the provider has just returned, unless it is
// the last one.
func (r *statementRows) advance(rows int) error {
	if r.next == "" {
		return nil
	}
	return r.pages.Advance("row", rows, r.next)
}

func (r *statementRows) Next(dest []driver.Value) error {
	if !r.started {
		r.started, r.rows = true, r.result.GetRows()
	}
	for r.index >= len(r.rows) {
		if r.next == "" {
			return io.EOF
		}
		page, err := r.conn.session.target.host.client.ReadStatementRows(r.ctx, &protocol.ReadStatementRowsRequest{
			SessionId: r.conn.session.remote.GetId(), PageToken: r.next, MaxRows: r.maxRows, ColumnCount: uint32(len(r.result.GetColumns()))}) // #nosec G115 -- a result's columns fit one reply
		if err != nil {
			return err
		}
		r.rows, r.index, r.next = page.GetRows(), 0, page.GetNextPageToken()
		if err := r.advance(len(r.rows)); err != nil {
			return err
		}
	}
	for i, value := range r.rows[r.index].GetValues() {
		converted, err := driverValueOf(value)
		if err != nil {
			return err
		}
		dest[i] = converted
	}
	r.index++
	return nil
}

// driverValueOf is the database/sql value of a wire value: the Go value the
// built-in drivers scan for the same kind. A decimal is its digits with the
// point placed, an unsigned value above int64 its decimal text, a date its
// midnight in UTC, an interval its text, and a native value its payload.
func driverValueOf(value *protocol.DataValue) (driver.Value, error) {
	switch v := value.GetValue().(type) {
	case *protocol.DataValue_Null:
		return nil, nil
	case *protocol.DataValue_BoolValue:
		return v.BoolValue, nil
	case *protocol.DataValue_Int64Value:
		return v.Int64Value, nil
	case *protocol.DataValue_Uint64Value:
		if v.Uint64Value > math.MaxInt64 {
			return fmt.Sprint(v.Uint64Value), nil
		}
		return int64(v.Uint64Value), nil
	case *protocol.DataValue_DoubleValue:
		return v.DoubleValue, nil
	case *protocol.DataValue_StringValue:
		return v.StringValue, nil
	case *protocol.DataValue_BytesValue:
		return v.BytesValue, nil
	case *protocol.DataValue_DecimalValue:
		return decimalText(v.DecimalValue), nil
	case *protocol.DataValue_TimestampValue:
		return time.Unix(v.TimestampValue.GetSeconds(), int64(v.TimestampValue.GetNanos())).UTC(), nil
	case *protocol.DataValue_DateValue:
		return time.Unix(v.DateValue*86400, 0).UTC(), nil
	case *protocol.DataValue_IntervalValue:
		interval := v.IntervalValue
		return fmt.Sprintf("%d months %d days %d nanoseconds", interval.GetMonths(), interval.GetDays(), interval.GetNanoseconds()), nil
	case *protocol.DataValue_JsonValue:
		return v.JsonValue, nil
	case *protocol.DataValue_NativeValue:
		return v.NativeValue.GetPayload(), nil
	default:
		return nil, fmt.Errorf("a statement result holds an unset value")
	}
}

type statementStmt struct {
	conn  *statementConn
	query string
}

func (s *statementStmt) Close() error  { return nil }
func (s *statementStmt) NumInput() int { return -1 }

func (s *statementStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.conn.ExecContext(context.Background(), s.query, namedValues(args))
}

func (s *statementStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.conn.QueryContext(context.Background(), s.query, namedValues(args))
}

func (s *statementStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *statementStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

func namedValues(args []driver.Value) []driver.NamedValue {
	named := make([]driver.NamedValue, len(args))
	for i, value := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: value}
	}
	return named
}
