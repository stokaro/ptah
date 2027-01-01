package migrator_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
	"modernc.org/sqlite"

	"ptah.run/dbschema"
	"ptah.run/migration/migrator"
)

var errSessionGone = errors.New("connection reset")

// lossyConnector opens SQLite connections whose transactions cannot be rolled
// back from the given one on, counted from 1. It is what a server that ends a
// session leaves behind: the queries before it have their answers, and the
// cleanup has no session to run in.
type lossyConnector struct {
	path     string
	failFrom int
	rolled   *int
}

func (l lossyConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := l.Driver().Open(l.path)
	if err != nil {
		return nil, err
	}
	return lossyConn{Conn: conn, lossy: l}, nil
}

func (lossyConnector) Driver() driver.Driver { return &sqlite.Driver{} }

type lossyConn struct {
	driver.Conn
	lossy lossyConnector
}

func (c lossyConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return lossyTx{Tx: tx, lossy: c.lossy}, nil
}

type lossyTx struct {
	driver.Tx
	lossy lossyConnector
}

func (t lossyTx) Rollback() error {
	*t.lossy.rolled++
	err := t.Tx.Rollback()
	if *t.lossy.rolled < t.lossy.failFrom {
		return err
	}
	return errors.Join(err, errSessionGone)
}

// lossyConnection connects to an empty SQLite database whose rollbacks fail
// from failFrom on.
func lossyConnection(c *qt.C, failFrom int) *dbschema.DatabaseConnection {
	c.Helper()
	pool := sql.OpenDB(lossyConnector{path: filepath.Join(c.TempDir(), "lossy.db"), failFrom: failFrom, rolled: new(int)})
	c.Cleanup(func() { _ = pool.Close() })
	conn, err := dbschema.ConnectWithPool(c.Context(), pool, "sqlite")
	c.Assert(err, qt.IsNil)
	return conn
}

// A run that cannot end a session stops with an error, and keeps what it had
// found: an assertion that did not hold is a finding whatever happened to a
// later one, or to its own session. The report says that it is not a complete
// one.
func TestVerifyChecks_FailurePath_KeepsTheResultsOfALostSession(t *testing.T) {
	const missing = "SELECT COUNT(*) = 0 FROM nowhere"
	tests := []struct {
		name   string
		last   migrator.Check
		status migrator.VerifyStatus
		reason string
		want   string
	}{
		{name: "after an assertion error", last: migrator.Check{Name: "second", Assert: missing},
			status: migrator.VerifyStatusErrored, reason: `(?s).*no such table: nowhere.*`,
			want: `check second could not run: (?s).*no such table: nowhere.* \(assert: SELECT COUNT\(\*\) = 0 FROM nowhere\); ` +
				`its session could not be ended: roll back transaction: .*connection reset`},
		{name: "after an assertion that held", last: migrator.Check{Name: "second", Assert: "SELECT 1"},
			status: migrator.VerifyStatusVerified, reason: "<nil>",
			want: `(?s)the session of check second could not be ended: roll back transaction: .*connection reset`},
		{name: "after an assertion that did not hold", last: migrator.Check{Name: "second", Assert: "SELECT 1 = 2"},
			status: migrator.VerifyStatusFailed, reason: "<nil>",
			want: `(?s)the session of check second could not be ended: roll back transaction: .*connection reset`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			conn := lossyConnection(c, 2)

			report, err := migrator.VerifyChecks(c.Context(), conn, []migrator.Check{
				{Name: "first", Assert: "SELECT 1 = 2"}, test.last, {Name: "third", Assert: "SELECT 1"},
			})

			c.Assert(err, qt.ErrorIs, errSessionGone)
			c.Assert(err, qt.ErrorMatches, test.want)
			c.Assert(report.Results, qt.HasLen, 2)
			c.Assert(report.Results[0], qt.Equals,
				migrator.VerifyResult{Name: "first", Assert: "SELECT 1 = 2", Status: migrator.VerifyStatusFailed})
			c.Assert(report.Results[1].Name, qt.Equals, "second")
			c.Assert(report.Results[1].Status, qt.Equals, test.status)
			c.Assert(fmt.Sprint(report.Results[1].Err), qt.Matches, test.reason)
			c.Assert(report.Incomplete, qt.IsTrue)
			c.Assert(report.Verdict(), qt.Equals, migrator.VerifyVerdictIncomplete)
			c.Assert(report.Verified(), qt.IsFalse)
		})
	}
}
