package viewcolumns_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/viewcolumns"
)

// TestColumns reads the name each item gives its column. The queries are what
// ALL_VIEWS holds on Oracle 23.26.4, which writes a star out as its columns.
func TestColumns(t *testing.T) {
	tests := []struct {
		name, body string
		want       []viewcolumns.Column
	}{
		{name: "columns", body: `SELECT id, t.b, app.t."mC" FROM t`, want: []viewcolumns.Column{{Text: "id", Name: "id"}, {Text: "t.b", Name: "b"}, {Text: `app.t."mC"`, Name: `"mC"`}}},
		{name: "a star the server wrote out", body: `SELECT t."ID",t."B", 1 AS one FROM vt t`, want: []viewcolumns.Column{{Text: `t."ID"`, Name: `"ID"`}, {Text: `t."B"`, Name: `"B"`}, {Text: "1 AS one", Name: "one"}}},
		{name: "aliases", body: `SELECT id a, b "Bb", id + 1 AS n, (id) c FROM t`, want: []viewcolumns.Column{{Text: "id a", Name: "a"}, {Text: `b "Bb"`, Name: `"Bb"`}, {Text: "id + 1 AS n", Name: "n"}, {Text: "(id) c", Name: "c"}}},
		{name: "a column in parentheses or behind a plus", body: "SELECT (a), ((t.b)), +c, (+(d)) FROM t", want: []viewcolumns.Column{{Text: "(a)", Name: "a"}, {Text: "((t.b))", Name: "b"}, {Text: "+c", Name: "c"}, {Text: "(+(d))", Name: "d"}}},
		{name: "steps into a document", body: "SELECT t.js.a.b, t.js.a, t.js.a[0], t.js.a[0].b FROM t", want: []viewcolumns.Column{
			{Text: "t.js.a.b", Steps: []string{"t", "js", "a", "b"}}, {Text: "t.js.a", Name: "a"},
			{Text: "t.js.a[0]", Steps: []string{"t", "js", "a"}}, {Text: "t.js.a[0].b", Steps: []string{"t", "js", "a", "b"}}}},
		{name: "operands in parentheses", body: "SELECT (a)+(b), (a, b) FROM t", want: []viewcolumns.Column{{Text: "(a)+(b)"}, {Text: "(a, b)"}}},
		{name: "expressions without a name", body: "SELECT SUM(id), -id, CASE WHEN b = 'x' THEN 1 END, 2 FROM t", want: []viewcolumns.Column{{Text: "SUM(id)"}, {Text: "-id"}, {Text: "CASE WHEN b = 'x' THEN 1 END"}, {Text: "2"}}},
		{name: "calls of one engine", body: "SELECT MAX(n) KEEP (DENSE_RANK FIRST ORDER BY id) AS mx, LISTAGG(n, ',') WITHIN GROUP (ORDER BY id) ls, COUNT(*) OVER (PARTITION BY id) c FROM t",
			want: []viewcolumns.Column{{Text: "MAX(n) KEEP (DENSE_RANK FIRST ORDER BY id) AS mx", Name: "mx"}, {Text: "LISTAGG(n, ',') WITHIN GROUP (ORDER BY id) ls", Name: "ls"}, {Text: "COUNT(*) OVER (PARTITION BY id) c", Name: "c"}}},
		{name: "a comment and a line break", body: "SELECT id -- the key\n , b /* x */ AS y FROM t", want: []viewcolumns.Column{{Text: "id", Name: "id"}, {Text: "b /* x */ AS y", Name: "y"}}},
		{name: "a hint", body: "SELECT /*+ PARALLEL */ DISTINCT id FROM t", want: []viewcolumns.Column{{Text: "id", Name: "id"}}},
		{name: "the first branch", body: "SELECT id FROM t UNION ALL SELECT 2 FROM dual", want: []viewcolumns.Column{{Text: "id", Name: "id"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := viewcolumns.Columns(test.body, "oracle")
			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

func TestColumns_FailurePath(t *testing.T) {
	for _, body := range []string{"SELECT * FROM t", "SELECT t.*, 1 AS one FROM t", "WITH w AS (SELECT 1 FROM dual) SELECT a FROM w", ""} {
		t.Run(body, func(t *testing.T) {
			c := qt.New(t)
			got, err := viewcolumns.Columns(body, "oracle")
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
