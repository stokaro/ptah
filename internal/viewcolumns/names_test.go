package viewcolumns_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/viewcolumns"
)

// TestOwnNames reads the name each item gives its column. The queries are what
// ALL_VIEWS holds on Oracle 23.26.4, which writes a star out as its columns.
func TestOwnNames(t *testing.T) {
	tests := []struct {
		name, body string
		want       []string
	}{
		{name: "columns", body: `SELECT id, t.b, app.t."mC" FROM t`, want: []string{"id", "b", `"mC"`}},
		{name: "a star the server wrote out", body: `SELECT t."ID",t."B", 1 AS one FROM vt t`, want: []string{`"ID"`, `"B"`, "one"}},
		{name: "aliases", body: `SELECT id a, b "Bb", id + 1 AS n FROM t`, want: []string{"a", `"Bb"`, "n"}},
		{name: "expressions without a name", body: "SELECT SUM(id), -id, CASE WHEN b = 'x' THEN 1 END, 2 FROM t", want: []string{"", "", "", ""}},
		{name: "calls of one engine", body: "SELECT MAX(n) KEEP (DENSE_RANK FIRST ORDER BY id) AS mx, LISTAGG(n, ',') WITHIN GROUP (ORDER BY id) ls, COUNT(*) OVER (PARTITION BY id) c FROM t",
			want: []string{"mx", "ls", "c"}},
		{name: "a comment and a line break", body: "SELECT id -- the key\n , b /* x */ AS y FROM t", want: []string{"id", "y"}},
		{name: "a hint", body: "SELECT /*+ PARALLEL */ DISTINCT id FROM t", want: []string{"id"}},
		{name: "the first branch", body: "SELECT id FROM t UNION ALL SELECT 2 FROM dual", want: []string{"id"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := viewcolumns.OwnNames(test.body, "oracle")
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestOwnNames_FailurePath(t *testing.T) {
	for _, body := range []string{"SELECT * FROM t", "SELECT t.*, 1 AS one FROM t", "WITH w AS (SELECT 1 FROM dual) SELECT a FROM w", ""} {
		t.Run(body, func(t *testing.T) {
			c := qt.New(t)
			got, err := viewcolumns.OwnNames(body, "oracle")
			c.Assert(err, qt.ErrorIs, viewcolumns.ErrUnreadableSelectList)
			c.Assert(got, qt.IsNil)
		})
	}
}

// TestFirstQuery finds the query that names a view's columns behind a WITH
// clause and inside parentheses.
func TestFirstQuery(t *testing.T) {
	tests := []struct{ name, body, want string }{
		{name: "a query", body: "SELECT a FROM t ORDER BY 1", want: "SELECT a FROM t ORDER BY 1"},
		{name: "a WITH clause", body: "WITH w AS (SELECT 1 a FROM dual), x (b) AS (SELECT a FROM w) SELECT b FROM x", want: "SELECT b FROM x"},
		{name: "parentheses", body: "((SELECT a FROM t))", want: "SELECT a FROM t"},
		{name: "a set operation in parentheses", body: "(SELECT a FROM t) UNION (SELECT b FROM t)", want: "SELECT a FROM t"},
		{name: "a WITH clause in parentheses", body: "(WITH w AS (SELECT 1 a FROM dual) SELECT a FROM w)", want: "SELECT a FROM w"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			start, end, err := viewcolumns.FirstQuery(test.body, "oracle")
			c.Assert(err, qt.IsNil)
			c.Assert(test.body[start:end], qt.Equals, test.want)
		})
	}
}

func TestFirstQuery_FailurePath(t *testing.T) {
	for _, body := range []string{"", "TABLE t", "(SELECT a FROM t", "WITH w AS (SELECT 1 FROM dual)"} {
		t.Run(body, func(t *testing.T) {
			c := qt.New(t)
			_, _, err := viewcolumns.FirstQuery(body, "oracle")
			c.Assert(err, qt.ErrorIs, viewcolumns.ErrUnreadableSelectList)
		})
	}
}
