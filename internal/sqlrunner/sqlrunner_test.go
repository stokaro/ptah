package sqlrunner_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/sqlrunner"
)

// returnsSoon fails the test when run does not return.
func returnsSoon(c *qt.C, run func() error) error {
	c.Helper()
	done := make(chan error, 1)
	go func() { done <- run() }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		c.Fatal("the call did not return")
		return nil
	}
}

// pinnedRunner pins one session of a database whose queries and statements fail
// with failure while it is not nil.
func pinnedRunner(c *qt.C, failure *error) *sqlrunner.Conn {
	c.Helper()
	db := dbtest.OpenWithExec(c,
		func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
			return dbtest.QueryResult{Columns: []string{"value"}, Rows: [][]driver.Value{{int64(1)}}}, *failure
		},
		func(string, []driver.NamedValue) (driver.Result, error) { return driver.RowsAffected(1), *failure },
	)
	conn, err := db.SQL.Conn(c.Context())
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { c.Check(sqlrunner.Release(conn, "the session"), qt.IsNil) })
	return sqlrunner.NewConn(c.Context(), conn)
}

// runnerCalls are the ways to send a statement.
var runnerCalls = []struct {
	name string
	send func(ctx context.Context, runner sqlrunner.Runner) error
}{
	{name: "Exec", send: func(_ context.Context, runner sqlrunner.Runner) error {
		_, err := runner.Exec("DELETE FROM t")
		return err
	}},
	{name: "ExecContext", send: func(ctx context.Context, runner sqlrunner.Runner) error {
		_, err := runner.ExecContext(ctx, "DELETE FROM t")
		return err
	}},
	{name: "Query", send: func(_ context.Context, runner sqlrunner.Runner) error {
		return closeRows(runner.Query("SELECT 1"))
	}},
	{name: "QueryContext", send: func(ctx context.Context, runner sqlrunner.Runner) error {
		return closeRows(runner.QueryContext(ctx, "SELECT 1"))
	}},
	{name: "QueryRow", send: func(_ context.Context, runner sqlrunner.Runner) error {
		return runner.QueryRow("SELECT 1").Scan(new(int64))
	}},
	{name: "QueryRowContext", send: func(ctx context.Context, runner sqlrunner.Runner) error {
		return runner.QueryRowContext(ctx, "SELECT 1").Scan(new(int64))
	}},
}

// closeRows closes the rows of a query that returned some.
func closeRows(rows *sql.Rows, err error) error {
	if err != nil {
		return err
	}
	return rows.Close()
}

// The server can close a session while a transaction is open on it. The statement
// that finds out returns, and so does the rollback.
func TestConn_ALostSessionReturnsInsideATransaction(t *testing.T) {
	for _, test := range runnerCalls {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var failure error
			runner := pinnedRunner(c, &failure)
			tx, err := runner.BeginTx(c.Context(), nil)
			c.Assert(err, qt.IsNil)
			failure = driver.ErrBadConn

			sent := returnsSoon(c, func() error { return test.send(c.Context(), runner) })

			c.Assert(sent, qt.ErrorIs, driver.ErrBadConn)
			c.Assert(returnsSoon(c, tx.Rollback), qt.IsNil)
		})
	}
}

// A statement works with no transaction, inside one, and after one ended.
func TestConn_StatementsAroundATransaction(t *testing.T) {
	for _, test := range runnerCalls {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var failure error
			runner := pinnedRunner(c, &failure)
			c.Assert(test.send(c.Context(), runner), qt.IsNil)
			tx, err := runner.BeginTx(c.Context(), nil)
			c.Assert(err, qt.IsNil)
			c.Assert(test.send(c.Context(), runner), qt.IsNil)
			c.Assert(tx.Commit(), qt.IsNil)

			c.Assert(test.send(c.Context(), runner), qt.IsNil)
		})
	}
}
