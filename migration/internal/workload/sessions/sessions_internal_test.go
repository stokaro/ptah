package sessions

// White-box testing required: what ends a session on the server belongs to an
// engine, and the exported API takes one from a live server alone. The time that is
// left for it decides whether a server that stopped answering is noticed, and no
// server stops on demand. So the session gets an end of the test's own here.

import (
	"context"
	"database/sql/driver"
	"errors"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	fakedb "ptah.run/internal/dbschema/dbtest"
)

// openSession is a session over a driver that answers every statement until its
// context ends, with an end that reports the time it was given and returns failure.
func openSession(c *qt.C, pool *Pool, id int, deadlines *[]time.Time, failure error) *session {
	c.Helper()
	server := fakedb.OpenWithExecContext(c, nil, func(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
		return driver.RowsAffected(0), ctx.Err()
	})
	conn, err := server.SQL.Conn(c.Context())
	c.Assert(err, qt.IsNil)
	return &session{conn: conn, pool: pool, id: id, end: func(ctx context.Context, _ *dbschema.DatabaseConnection) error {
		deadline, _ := ctx.Deadline()
		*deadlines = append(*deadlines, deadline)
		return failure
	}}
}

// A session that was cut off is ended when it closes, and not when the pool does,
// which can be long after: pgx gives a silent server 15 seconds, and looks after
// them as if the server had answered. The clock starts with the cut.
func TestSession_CloseEndsWhatWasCutOff(t *testing.T) {
	c := qt.New(t)
	canceled, cancel := context.WithCancel(c.Context())
	cancel()
	pool := &Pool{entries: map[string][]string{"read": {"SELECT 1"}}}
	var deadlines []time.Time
	silent := errors.New("the server did not answer")
	first, second := openSession(c, pool, 7, &deadlines, silent), openSession(c, pool, 8, &deadlines, nil)
	before := time.Now()
	c.Assert(first.Execute(canceled, "read"), qt.ErrorIs, context.Canceled)
	c.Assert(second.Execute(canceled, "read"), qt.ErrorIs, context.Canceled)
	after := time.Now()

	c.Assert(first.Close(), qt.IsNil)
	c.Assert(second.Close(), qt.IsNil)

	c.Assert(deadlines, qt.HasLen, 2)
	for _, deadline := range deadlines {
		c.Assert(deadline.Before(before.Add(endLimit)), qt.IsFalse)
		c.Assert(deadline.After(after.Add(endLimit)), qt.IsFalse)
	}
	c.Assert(endLimit < 15*time.Second, qt.IsTrue)
	c.Assert(pool.left, qt.DeepEquals, []string{"7"})
	c.Assert(pool.endErr, qt.ErrorIs, silent)
}

// A session whose statements ended by themselves needs nothing but its close.
func TestSession_CloseEndsNothingElse(t *testing.T) {
	c := qt.New(t)
	var deadlines []time.Time
	s := openSession(c, &Pool{entries: map[string][]string{"read": {"SELECT 1"}}}, 7, &deadlines, nil)

	c.Assert(s.Execute(c.Context(), "read"), qt.IsNil)
	c.Assert(s.Close(), qt.IsNil)

	c.Assert(deadlines, qt.HasLen, 0)
}
