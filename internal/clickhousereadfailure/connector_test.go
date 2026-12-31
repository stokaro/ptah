package clickhousereadfailure_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clickhousereadfailure"
)

const (
	setLimitText = "code: 191, message: Limit for rows or bytes in set exceeded, max rows: 1.00, current rows: 2.00"
	inURLSetHint = "; a limit in the URL's settings max_rows_in_set, in the settings of the connection's user, its roles or its profile or in the server's default stopped the read"
	// inURLStatementHint is inURLSetHint for a statement.
	inURLStatementHint = "; a limit in the URL's settings max_rows_in_set, in the settings of the connection's user, its roles or its profile or in the server's default stopped the statement"
)

func setLimit() error {
	return &clickhousedriver.Exception{Code: 191, Message: "Limit for rows or bytes in set exceeded, max rows: 1.00, current rows: 2.00"}
}

func inURL() clickhousereadfailure.Origin {
	return clickhousereadfailure.FromURL([]string{"max_rows_in_set"})
}

// Explain names the limit that stopped a read once, keeps the server's
// exception reachable, and leaves every other error as it is: io.EOF ends a
// read's rows and must stay itself.
func TestExplain_HappyPath(t *testing.T) {
	t.Run("a limit is named after the server's text", func(t *testing.T) {
		c := qt.New(t)
		err := clickhousereadfailure.Explain(setLimit(), inURL())
		c.Assert(err, qt.ErrorMatches, setLimitText+inURLSetHint)
		var exception *clickhousedriver.Exception
		c.Assert(err, qt.ErrorAs, &exception)
		c.Assert(exception.Code, qt.Equals, int32(191))
	})
	t.Run("a limit already named is named once", func(t *testing.T) {
		c := qt.New(t)
		once := clickhousereadfailure.Explain(setLimit(), inURL())
		err := clickhousereadfailure.Explain(once, clickhousereadfailure.UnknownURL())
		c.Assert(err, qt.Equals, once)
	})
	t.Run("a limit wrapped by a caller is named once", func(t *testing.T) {
		c := qt.New(t)
		wrapped := errors.Join(clickhousereadfailure.Explain(setLimit(), inURL()))
		c.Assert(clickhousereadfailure.Explain(wrapped, inURL()), qt.Equals, wrapped)
	})

	unchanged := []struct {
		name string
		err  error
	}{
		{name: "an exception that is no limit's", err: &clickhousedriver.Exception{Code: 60, Message: "Table t does not exist"}},
		{name: "a syntax error", err: &clickhousedriver.Exception{Code: 62, Message: "Syntax error"}},
		{name: "the end of the rows", err: io.EOF},
		{name: "no exception", err: errors.New("connection reset")},
		{name: "no error", err: nil},
	}
	for _, tc := range unchanged {
		t.Run(tc.name+" passes unchanged", func(t *testing.T) {
			c := qt.New(t)
			c.Assert(clickhousereadfailure.Explain(tc.err, inURL()), qt.Equals, tc.err)
		})
	}
}

// Annotate names any cause [clickhousereadfailure.Hint] names, and leaves an
// error Explain already explained as it is.
func TestAnnotate_HappyPath(t *testing.T) {
	t.Run("a cause other than a limit is named", func(t *testing.T) {
		c := qt.New(t)
		err := clickhousereadfailure.Annotate(
			&clickhousedriver.Exception{Code: 115, Message: "Unknown setting 'x'"}, clickhousereadfailure.FromURL(nil),
		)
		c.Assert(err, qt.ErrorMatches, `code: 115, message: Unknown setting 'x'; the URL's query string names x, a setting this server does not know: remove it from the URL`)
	})
	t.Run("a limit already named is named once", func(t *testing.T) {
		c := qt.New(t)
		once := clickhousereadfailure.Explain(setLimit(), inURL())
		c.Assert(clickhousereadfailure.Annotate(once, clickhousereadfailure.UnknownURL()), qt.Equals, once)
	})
	t.Run("no error stays none", func(t *testing.T) {
		c := qt.New(t)
		c.Assert(clickhousereadfailure.Annotate(nil, inURL()), qt.IsNil)
	})
}

// Every read through a pool the connector opens names the limit that stops
// it, whether the server refuses the query or fails it among its rows, and a
// read that succeeds returns its rows unchanged.
func TestConnector_HappyPath(t *testing.T) {
	t.Run("rows read through the connector", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{rows: &fakeRows{steps: []fakeStep{{value: "a"}, {value: "b"}, {err: io.EOF}}}})
		rows, err := db.QueryContext(context.Background(), "SELECT name FROM system.tables")
		c.Assert(err, qt.IsNil)
		defer func() { _ = rows.Close() }()
		types, err := rows.ColumnTypes()
		c.Assert(err, qt.IsNil)
		c.Assert(types[0].DatabaseTypeName(), qt.Equals, "String")
		var names []string
		for rows.Next() {
			var name string
			c.Assert(rows.Scan(&name), qt.IsNil)
			names = append(names, name)
		}
		c.Assert(rows.Err(), qt.IsNil)
		c.Assert(names, qt.DeepEquals, []string{"a", "b"})
	})
	t.Run("a prepared statement's rows committed through the connector", func(t *testing.T) {
		c := qt.New(t)
		conn := &fakeConn{}
		db := openFake(c, conn)
		tx, err := db.BeginTx(context.Background(), nil)
		c.Assert(err, qt.IsNil)
		stmt, err := tx.PrepareContext(context.Background(), "INSERT INTO t")
		c.Assert(err, qt.IsNil)
		_, err = stmt.ExecContext(context.Background(), 1)
		c.Assert(err, qt.IsNil)
		c.Assert(stmt.Close(), qt.IsNil)
		c.Assert(tx.Commit(), qt.IsNil)
		c.Assert(conn.committed, qt.IsTrue)
	})
}

// A row a read returns allocates nothing in the wrapper: Next returns nil for
// each row, and only a failure is read as a server exception.
func TestConnector_ReadsARowWithoutAnAllocation(t *testing.T) {
	c := qt.New(t)
	endless := &endlessRows{}
	conn, err := clickhousereadfailure.Connector(fakeDriver{conn: &fakeConn{rows: endless}}, "dsn", inURL()).
		Connect(context.Background())
	c.Assert(err, qt.IsNil)
	queryer, ok := conn.(driver.QueryerContext)
	c.Assert(ok, qt.IsTrue)
	rows, err := queryer.QueryContext(context.Background(), "SELECT name FROM system.tables", nil)
	c.Assert(err, qt.IsNil)
	c.Assert(rows, qt.Not(qt.Equals), driver.Rows(endless))
	dest := make([]driver.Value, 1)

	allocations := testing.AllocsPerRun(1000, func() { _ = rows.Next(dest) })

	c.Assert(allocations, qt.Equals, float64(0))
	c.Assert(dest[0], qt.Equals, driver.Value("a"))
}

func TestConnector_FailurePath(t *testing.T) {
	t.Run("a limit refuses the query", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{queryErr: setLimit()})
		var one int
		err := db.QueryRowContext(context.Background(), "SELECT 1 WHERE 1 IN (SELECT number FROM numbers(2))").Scan(&one)
		c.Assert(err, qt.ErrorMatches, setLimitText+inURLSetHint)
		c.Assert(one, qt.Equals, 0)
	})
	t.Run("a limit fails a row", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{rows: &fakeRows{steps: []fakeStep{{value: "a"}, {err: setLimit()}}}})
		rows, err := db.QueryContext(context.Background(), "SELECT name FROM system.tables")
		c.Assert(err, qt.IsNil)
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var name string
			c.Assert(rows.Scan(&name), qt.IsNil)
		}
		c.Assert(rows.Err(), qt.ErrorMatches, setLimitText+inURLSetHint)
	})
	t.Run("a limit stops a statement", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{execErr: setLimit()})
		result, err := db.ExecContext(context.Background(), "INSERT INTO t SELECT 1 WHERE 1 IN (SELECT number FROM numbers(2))")
		c.Assert(err, qt.ErrorMatches, setLimitText+
			"; a limit in the URL's settings max_rows_in_set, in the settings of the connection's user, its roles or its profile or in the server's default stopped the statement")
		c.Assert(result, qt.IsNil)
	})
	t.Run("a statement's failure that is no limit's keeps the server's text", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{execErr: &clickhousedriver.Exception{Code: 62, Message: "Syntax error"}})
		_, err := db.ExecContext(context.Background(), "INSERT INTO")
		c.Assert(err, qt.ErrorMatches, "code: 62, message: Syntax error")
	})
	t.Run("a limit stops a prepared statement", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{prepareErr: setLimit()})
		tx, err := db.BeginTx(context.Background(), nil)
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() { _ = tx.Rollback() })
		stmt, err := tx.PrepareContext(context.Background(), "INSERT INTO t")
		c.Assert(err, qt.ErrorMatches, setLimitText+inURLStatementHint)
		c.Assert(stmt, qt.IsNil)
	})
	t.Run("a limit stops a prepared statement's row", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{stmtExecErr: setLimit()})
		tx, err := db.BeginTx(context.Background(), nil)
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() { _ = tx.Rollback() })
		stmt, err := tx.PrepareContext(context.Background(), "INSERT INTO t")
		c.Assert(err, qt.IsNil)
		result, err := stmt.ExecContext(context.Background(), 1)
		c.Assert(err, qt.ErrorMatches, setLimitText+inURLStatementHint)
		c.Assert(result, qt.IsNil)
	})
	t.Run("a limit stops the commit that sends the rows", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{commitErr: setLimit()})
		tx, err := db.BeginTx(context.Background(), nil)
		c.Assert(err, qt.IsNil)
		c.Assert(tx.Commit(), qt.ErrorMatches, setLimitText+inURLStatementHint)
	})
	t.Run("a connection that lacks a method of clickhouse-go's", func(t *testing.T) {
		c := qt.New(t)
		db := sql.OpenDB(clickhousereadfailure.Connector(bareDriver{}, "dsn", inURL()))
		c.Cleanup(func() { _ = db.Close() })
		err := db.PingContext(context.Background())
		c.Assert(err, qt.ErrorMatches, `the clickhouse driver's connection clickhousereadfailure_test.bareConn lacks a method of clickhouse-go's`)
	})
}

// TestConnector_NamesALimitTheStatementSets_HappyPath runs statements that a
// limit stops. The statement's SETTINGS clause is where the limit is set when it
// gives the setting whose breach the server reports the reported maximum, and
// its value takes the place of the URL's. The messages are the ones ClickHouse
// 26.12 and 24.10 answer to a statement that sets the setting.
func TestConnector_NamesALimitTheStatementSets_HappyPath(t *testing.T) {
	const (
		byUser    = "in the settings of the connection's user, its roles or its profile or in the server's default stopped the statement"
		elsewhere = "in the URL's settings max_rows_in_set, " + byUser
	)
	tests := []struct {
		name      string
		statement string
		err       *clickhousedriver.Exception
		want      string
	}{
		{
			name: "a time limit", statement: "INSERT INTO t SELECT 1 SETTINGS max_execution_time = 1",
			err: &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded: elapsed 1000.078 ms, maximum: 1000.000 ms."}, want: "the statement's own SETTINGS clause sets max_execution_time, the limit that stopped it",
		},
		{
			name: "a time limit in seconds", statement: "INSERT INTO t SELECT 1 SETTINGS max_execution_time = 1.2345678",
			err: &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded: elapsed 1.234836865 seconds, maximum: 1.234567."}, want: "the statement's own SETTINGS clause sets max_execution_time, the limit that stopped it",
		},
		{
			name: "a number in quotes", statement: "INSERT INTO t SELECT 1 SETTINGS max_result_rows = '0x4D2'",
			err: &clickhousedriver.Exception{Code: 396, Message: "Limit for result exceeded, max rows: 1.23 thousand, current rows: 65.41 thousand."}, want: "the statement's own SETTINGS clause sets max_result_rows, the limit that stopped it",
		},
		{
			name: "the last value of a name", statement: "INSERT INTO t SELECT 1 SETTINGS max_result_rows = 3, max_result_bytes = 5, max_result_rows = 5",
			err: &clickhousedriver.Exception{Code: 396, Message: "Limit for result exceeded, max rows: 5.00, current rows: 10.00."}, want: "the statement's own SETTINGS clause sets max_result_rows, the limit that stopped it",
		},
		{
			name: "the clause behind a subquery's", statement: "INSERT INTO t SELECT * FROM (SELECT 1 SETTINGS max_execution_time = 5) SETTINGS max_execution_time = 2 FORMAT Null",
			err: &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded: elapsed 2.000189347 seconds, maximum: 2."}, want: "the statement's own SETTINGS clause sets max_execution_time, the limit that stopped it",
		},
		{
			name: "among other settings", statement: "INSERT INTO t SELECT 1 settings max_threads = 1, join_algorithm = 'auto,hash', `max_ast_elements` = 10",
			err: &clickhousedriver.Exception{Code: 168, Message: "AST is too big. Maximum: 10"}, want: "the statement's own SETTINGS clause sets max_ast_elements, the limit that stopped it",
		},
		{
			name: "a clause of a subquery", statement: "INSERT INTO t SELECT * FROM (SELECT 1 SETTINGS max_columns_to_read = 1) FORMAT Null",
			err:  &clickhousedriver.Exception{Code: 161, Message: "Limit for number of columns to read exceeded. Requested: 44, maximum: 1"},
			want: "a limit in a SETTINGS clause of the statement (max_columns_to_read), " + elsewhere,
		},
		{
			name: "a subquery's clause with another value", statement: "INSERT INTO t SELECT * FROM (SELECT 1 SETTINGS max_execution_time = 100)",
			err: &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded: elapsed 1.000212779 seconds, maximum: 1."}, want: "a time limit " + byUser,
		},
		{
			name: "one query of a union", statement: "SELECT 1 SETTINGS max_rows_in_set = 7 UNION ALL SELECT 2 SETTINGS max_threads = 1",
			err:  &clickhousedriver.Exception{Code: 191, Message: "Limit for IN-set exceeded, max rows: 7.00, current rows: 10.00"},
			want: "a limit in a SETTINGS clause of the statement (max_rows_in_set), " + elsewhere,
		},
		{
			// The server checks the text under the session's value first.
			name: "a value above the session's", statement: "INSERT INTO t SELECT 1 SETTINGS max_ast_depth = 1000000",
			err: &clickhousedriver.Exception{Code: 167, Message: "AST is too deep. Maximum: 1000"}, want: "a limit " + elsewhere,
		},
		{
			name: "a value the message cannot be compared with", statement: "INSERT INTO t SELECT 1 SETTINGS max_memory_usage = '10M'",
			err:  &clickhousedriver.Exception{Code: 241, Message: "Query memory limit exceeded: would use 13.60 MiB, maximum: 9.54 MiB"},
			want: "a limit in a SETTINGS clause of the statement (max_memory_usage), " + byUser,
		},
		{
			name: "a message without a maximum", statement: "INSERT INTO t SELECT 1 SETTINGS max_execution_time = 1",
			err: &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded"}, want: "a time limit in a SETTINGS clause of the statement (max_execution_time), " + byUser,
		},
		{
			name: "the query's memory", statement: "INSERT INTO t SELECT 1 SETTINGS max_memory_usage = 10000000, max_memory_usage_for_user = 5",
			err: &clickhousedriver.Exception{Code: 241, Message: "Query memory limit exceeded: would use 13.60 MiB (attempt to allocate chunk of 8.00 MiB), maximum: 9.54 MiB: While executing AggregatingTransform."}, want: "the statement's own SETTINGS clause sets max_memory_usage, the limit that stopped it",
		},
		{
			name: "a query tree", statement: "INSERT INTO t SELECT 1 SETTINGS max_expanded_ast_elements = 1",
			err: &clickhousedriver.Exception{Code: 36, Message: "Query tree is too big. Maximum: 1"}, want: "the statement's own SETTINGS clause sets max_expanded_ast_elements, the limit that stopped it",
		},
		{
			name: "another setting", statement: "INSERT INTO t SELECT 1 SETTINGS max_execution_time = 1",
			err: &clickhousedriver.Exception{Code: 168, Message: "AST is too big. Maximum: 50000"}, want: "a limit " + elsewhere,
		},
		{
			name: "a limit turned off", statement: "INSERT INTO t SELECT 1 SETTINGS max_execution_time = 0",
			err: &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded"}, want: "a time limit " + byUser,
		},
		{
			// The server reads the statement under the session's value.
			name: "a limit the clause cannot set", statement: "INSERT INTO t SELECT 1 SETTINGS max_query_size = 10",
			err: &clickhousedriver.Exception{Code: 62, Message: "Syntax error: failed at position 262144: Max query size exceeded"}, want: "a limit " + elsewhere,
		},
		{
			name: "the word in a string and a comment", statement: "INSERT INTO t SELECT 'SETTINGS max_execution_time = 1' -- SETTINGS max_execution_time = 1",
			err: &clickhousedriver.Exception{Code: 159, Message: "Timeout exceeded"}, want: "a time limit " + byUser,
		},
		{
			name: "the server's memory", statement: "INSERT INTO t SELECT 1 SETTINGS max_memory_usage = 1000",
			err: &clickhousedriver.Exception{Code: 241, Message: "(total) memory limit exceeded"}, want: "the server's memory limit, max_server_memory_usage in its configuration, stopped the statement: no setting of the session raises it",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := openFake(c, &fakeConn{execErr: test.err})

			_, err := db.ExecContext(c.Context(), test.statement)

			c.Assert(err, qt.IsNotNil)
			c.Assert(err.Error(), qt.Equals, test.err.Error()+"; "+test.want)
		})
	}
}

// TestConnector_NamesALimitEachCallSets_HappyPath covers the other calls that
// hold a statement: a query and its rows, and a prepared INSERT with its rows
// and its commit.
func TestConnector_NamesALimitEachCallSets_HappyPath(t *testing.T) {
	const own = "'s own SETTINGS clause sets max_rows_in_set, the limit that stopped it"
	const insert = "INSERT INTO t SETTINGS max_rows_in_set = 1 VALUES"
	t.Run("a query", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{queryErr: setLimit()})
		var one int
		err := db.QueryRowContext(c.Context(), "SELECT 1 SETTINGS max_rows_in_set = 1").Scan(&one)
		c.Assert(err, qt.ErrorMatches, setLimitText+"; the read"+own)
		c.Assert(one, qt.Equals, 0)
	})
	t.Run("a row", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{rows: &fakeRows{steps: []fakeStep{{err: setLimit()}}}})
		rows, err := db.QueryContext(c.Context(), "SELECT 1 SETTINGS max_rows_in_set = 1")
		c.Assert(err, qt.IsNil)
		defer func() { _ = rows.Close() }()
		c.Assert(rows.Next(), qt.IsFalse)
		c.Assert(rows.Err(), qt.ErrorMatches, setLimitText+"; the read"+own)
	})
	t.Run("a prepared row", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{stmtExecErr: setLimit()})
		tx, err := db.BeginTx(c.Context(), nil)
		c.Assert(err, qt.IsNil)
		c.Cleanup(func() { _ = tx.Rollback() })
		stmt, err := tx.PrepareContext(c.Context(), insert)
		c.Assert(err, qt.IsNil)
		_, err = stmt.ExecContext(c.Context(), 1)
		c.Assert(err, qt.ErrorMatches, setLimitText+"; the statement"+own)
	})
	t.Run("the commit that sends the rows", func(t *testing.T) {
		c := qt.New(t)
		db := openFake(c, &fakeConn{commitErr: setLimit()})
		tx, err := db.BeginTx(c.Context(), nil)
		c.Assert(err, qt.IsNil)
		_, err = tx.PrepareContext(c.Context(), insert)
		c.Assert(err, qt.IsNil)
		c.Assert(tx.Commit(), qt.ErrorMatches, setLimitText+"; the statement"+own)
	})
}

func openFake(c *qt.C, conn *fakeConn) *sql.DB {
	db := sql.OpenDB(clickhousereadfailure.Connector(fakeDriver{conn: conn}, "dsn", inURL()))
	c.Cleanup(func() { _ = db.Close() })
	return db
}

// fakeDriver opens conn, a connection with every method clickhouse-go's has.
type fakeDriver struct{ conn *fakeConn }

func (d fakeDriver) Open(string) (driver.Conn, error) { return d.conn, nil }

type fakeConn struct {
	rows        driver.Rows
	queryErr    error
	execErr     error
	prepareErr  error
	stmtExecErr error
	commitErr   error
	committed   bool
}

func (*fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.ErrUnsupported }
func (*fakeConn) Close() error                        { return nil }
func (*fakeConn) Begin() (driver.Tx, error)           { return nil, errors.ErrUnsupported }
func (c *fakeConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return fakeTx{conn: c}, nil
}

func (c *fakeConn) PrepareContext(context.Context, string) (driver.Stmt, error) {
	return fakeStmt{execErr: c.stmtExecErr}, c.prepareErr
}

func (c *fakeConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(0), c.execErr
}

func (c *fakeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return c.rows, c.queryErr
}

func (*fakeConn) Ping(context.Context) error               { return nil }
func (*fakeConn) ResetSession(context.Context) error       { return nil }
func (*fakeConn) CheckNamedValue(*driver.NamedValue) error { return nil }

// fakeTx commits as clickhouse-go's transaction does: it sends the rows of
// the statement it prepared, and fails with the connection's commitErr.
type fakeTx struct{ conn *fakeConn }

func (t fakeTx) Commit() error {
	t.conn.committed = t.conn.commitErr == nil
	return t.conn.commitErr
}
func (fakeTx) Rollback() error { return nil }

// fakeStmt is a prepared INSERT as clickhouse-go's is: Exec and ExecContext,
// and a Query that fails.
type fakeStmt struct{ execErr error }

func (fakeStmt) Close() error  { return nil }
func (fakeStmt) NumInput() int { return -1 }
func (s fakeStmt) Exec([]driver.Value) (driver.Result, error) {
	return driver.RowsAffected(0), s.execErr
}
func (s fakeStmt) ExecContext(context.Context, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(0), s.execErr
}
func (fakeStmt) Query([]driver.Value) (driver.Rows, error) { return nil, errors.ErrUnsupported }

// endlessRows returns the row "a" on every call of Next, without an
// allocation of its own.
type endlessRows struct{}

func (*endlessRows) Columns() []string { return []string{"name"} }
func (*endlessRows) Close() error      { return nil }
func (*endlessRows) Next(dest []driver.Value) error {
	dest[0] = "a"
	return nil
}
func (*endlessRows) ColumnTypeScanType(int) reflect.Type        { return reflect.TypeFor[string]() }
func (*endlessRows) ColumnTypeDatabaseTypeName(int) string      { return "String" }
func (*endlessRows) ColumnTypeNullable(int) (nullable, ok bool) { return false, true }
func (*endlessRows) ColumnTypePrecisionScale(int) (precision, scale int64, ok bool) {
	return 0, 0, false
}
func (*endlessRows) HasNextResultSet() bool { return false }
func (*endlessRows) NextResultSet() error   { return io.EOF }

// fakeStep is one call of Next: a row's value, or the error that ends the
// rows.
type fakeStep struct {
	value string
	err   error
}

type fakeRows struct{ steps []fakeStep }

func (*fakeRows) Columns() []string { return []string{"name"} }
func (*fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	step := r.steps[0]
	r.steps = r.steps[1:]
	dest[0] = step.value
	return step.err
}
func (*fakeRows) ColumnTypeScanType(int) reflect.Type                            { return reflect.TypeFor[string]() }
func (*fakeRows) ColumnTypeDatabaseTypeName(int) string                          { return "String" }
func (*fakeRows) ColumnTypeNullable(int) (nullable, ok bool)                     { return false, true }
func (*fakeRows) ColumnTypePrecisionScale(int) (precision, scale int64, ok bool) { return 0, 0, false }
func (*fakeRows) HasNextResultSet() bool                                         { return false }
func (*fakeRows) NextResultSet() error                                           { return io.EOF }

// bareDriver opens a connection with only the methods every driver has.
type bareDriver struct{}

func (bareDriver) Open(string) (driver.Conn, error) { return bareConn{}, nil }

type bareConn struct{}

func (bareConn) Prepare(string) (driver.Stmt, error) { return nil, errors.ErrUnsupported }
func (bareConn) Close() error                        { return nil }
func (bareConn) Begin() (driver.Tx, error)           { return nil, errors.ErrUnsupported }
