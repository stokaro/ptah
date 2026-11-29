package dbtest_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
)

// answerNothing answers every query with an empty result.
func answerNothing(string, []driver.NamedValue) (dbtest.QueryResult, error) {
	return dbtest.QueryResult{Columns: []string{"value"}}, nil
}

// A query whose ? placeholders and arguments agree in number runs. A ? in a
// string, a quoted identifier or a comment is not a placeholder, and a query
// that numbers its placeholders is not counted, since a ? there is an
// operator.
func TestBinds_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		query string
		args  []any
	}{
		{name: "one placeholder", query: "SELECT a FROM t WHERE b = ?", args: []any{"x"}},
		{name: "no placeholder", query: "SELECT a FROM t"},
		{name: "a string", query: "SELECT '?', 'it''s ?', 'back\\'slash ?' FROM t WHERE b = ?", args: []any{"x"}},
		{name: "a quoted identifier", query: "SELECT `a?`, \"b?\" FROM t WHERE c = ?", args: []any{"x"}},
		{name: "comments", query: "SELECT a /* ? */ FROM t -- ?\nWHERE b = ? # ?", args: []any{"x"}},
		{name: "numbered placeholders", query: "SELECT a FROM t WHERE doc ? 'k' AND b = $1", args: []any{"x"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenWithExec(t, answerNothing, nil)

			rows, err := db.SQL.QueryContext(c.Context(), test.query, test.args...)
			c.Assert(err, qt.IsNil)
			c.Assert(rows.Close(), qt.IsNil)
			_, err = db.SQL.ExecContext(c.Context(), test.query, test.args...)
			c.Assert(err, qt.IsNil)
		})
	}
}

// A query that binds a value fewer or more times than it has ? placeholders
// is refused with the error database/sql returns through go-sql-driver/mysql,
// on a query, an exec and a prepared statement, before the script sees it.
func TestBinds_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		args    []any
		wantErr string
	}{
		{name: "too few", args: []any{"x", "x"}, wantErr: "sql: expected 3 arguments, got 2"},
		{name: "too many", args: []any{"x", "x", "x", "x"}, wantErr: "sql: expected 3 arguments, got 4"},
		{name: "none", wantErr: "sql: expected 3 arguments, got 0"},
	}
	const query = "SELECT a FROM t WHERE (b = ? AND IF(@@x, c = ?, d = ?))"
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scripted := 0
			db := dbtest.OpenWithExec(t, func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
				scripted++
				return dbtest.QueryResult{}, nil
			}, nil)

			rows, err := db.SQL.QueryContext(c.Context(), query, test.args...)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(rows, qt.IsNil)
			_, err = db.SQL.ExecContext(c.Context(), query, test.args...)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			statement, err := db.SQL.PrepareContext(c.Context(), query)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(statement.Close(), qt.IsNil) })
			_, err = statement.QueryContext(c.Context(), test.args...)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(scripted, qt.Equals, 0)
		})
	}
}
