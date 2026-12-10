package dbtest_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
)

// twoRows answers every query with two rows of one column.
func twoRows(string, []driver.NamedValue) (dbtest.QueryResult, error) {
	return dbtest.QueryResult{Columns: []string{"n"}, Rows: [][]driver.Value{{int64(1)}, {int64(2)}}}, nil
}

func TestOpenOneConnection_HappyPath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, twoRows)

	rows, err := db.SQL.QueryContext(c.Context(), "SELECT n")
	c.Assert(err, qt.IsNil)
	var read []int64
	for rows.Next() {
		var n int64
		c.Assert(rows.Scan(&n), qt.IsNil)
		read = append(read, n)
	}
	c.Assert(rows.Err(), qt.IsNil)
	c.Assert(rows.Close(), qt.IsNil)
	var after int64
	afterErr := db.SQL.QueryRowContext(c.Context(), "SELECT n").Scan(&after)
	_, execErr := db.SQL.ExecContext(c.Context(), "SELECT n")

	c.Assert(read, qt.DeepEquals, []int64{1, 2})
	c.Assert(afterErr, qt.IsNil)
	c.Assert(after, qt.Equals, int64(1))
	c.Assert(execErr, qt.IsNil)
}

func TestOpenOneConnection_FailurePath(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(t, twoRows)

	rows, err := db.SQL.QueryContext(c.Context(), "SELECT n")
	c.Assert(err, qt.IsNil)
	c.Assert(rows.Next(), qt.IsTrue)
	var nested int64
	queryErr := db.SQL.QueryRowContext(c.Context(), "SELECT n").Scan(&nested)
	_, execErr := db.SQL.ExecContext(c.Context(), "SELECT n")
	tx, beginErr := db.SQL.BeginTx(c.Context(), nil)
	c.Assert(rows.Close(), qt.IsNil)

	c.Assert(queryErr, qt.ErrorIs, dbtest.ErrStatementWhileRowsOpen)
	c.Assert(nested, qt.Equals, int64(0))
	c.Assert(execErr, qt.ErrorIs, dbtest.ErrStatementWhileRowsOpen)
	c.Assert(beginErr, qt.ErrorIs, dbtest.ErrStatementWhileRowsOpen)
	c.Assert(tx, qt.IsNil)
}

// TestOpen_PoolsANestedQuery is the control: a pooled database answers a query
// sent while a result set is open, on a second connection, which is how a
// reader holding rows open passes every test written over [dbtest.Open].
func TestOpen_PoolsANestedQuery(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, twoRows)

	rows, err := db.SQL.QueryContext(c.Context(), "SELECT n")
	c.Assert(err, qt.IsNil)
	c.Assert(rows.Next(), qt.IsTrue)
	var nested int64
	nestedErr := db.SQL.QueryRowContext(c.Context(), "SELECT n").Scan(&nested)
	c.Assert(rows.Close(), qt.IsNil)

	c.Assert(nestedErr, qt.IsNil)
	c.Assert(nested, qt.Equals, int64(1))
}
