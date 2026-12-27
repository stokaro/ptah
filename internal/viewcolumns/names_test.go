package viewcolumns_test

import (
	"cmp"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/viewcolumns"
)

// TestColumns reads what each item says about the name of its column: a name,
// none, or nothing the text proves. The queries are what ALL_VIEWS holds on
// Oracle 23.26.4, which writes a star out as its columns.
func TestColumns(t *testing.T) {
	const none, doubt = "(none)", "(doubt)"
	tests := []struct {
		name, body string
		want       []string
	}{
		{name: "columns", body: `SELECT id, t.b, app.t."mC", x#y, höhe, имя FROM t`, want: []string{"id", "b", `"mC"`, "x#y", "höhe", "имя"}},
		{name: "a star the server wrote out", body: `SELECT t."ID",t."B", 1 AS one FROM vt t`, want: []string{`"ID"`, `"B"`, "one"}},
		{name: "aliases", body: `SELECT id a, b "Bb", id + 1 AS n, (id) c, a AS"x", 1 "n n" FROM t`, want: []string{"a", `"Bb"`, "n", "c", `"x"`, `"n n"`}},
		{name: "an alias right behind the expression", body: `SELECT COUNT(*)n, COUNT(*)"N", (a)n, 'x'n, a"B" FROM t`, want: []string{"n", `"N"`, "n", "n", `"B"`}},
		{name: "a column in parentheses or behind a plus", body: "SELECT (a), ((t.b)), +c, (+(d)) FROM t", want: []string{"a", "b", "c", "d"}},
		{name: "steps into a document", body: "SELECT t.js.a.b, t.js.a, t.js.a[0], t.js.a[0].b FROM t", want: []string{doubt, "a", doubt, doubt}},
		{name: "a number with letters", body: "SELECT 1n, 1d, 1.5f, a+1n FROM t", want: []string{doubt, doubt, doubt, doubt}},
		{name: "a prefix the reader does not name", body: "SELECT CONNECT_BY_ROOT a, PRIOR b FROM t", want: []string{doubt, doubt}},
		{name: "operands in parentheses", body: "SELECT (a)+(b), (a+c), ((COUNT(*))) FROM t", want: []string{none, none, none}},
		{name: "expressions without a name", body: "SELECT SUM(id), -id, CASE WHEN b = 'x' THEN 1 END, 2, 'x', a || b, pkg.f(a), t.js.a.string() FROM t",
			want: []string{none, none, none, none, none, none, none, none}},
		{name: "calls of one engine", body: "SELECT MAX(n) KEEP (DENSE_RANK FIRST ORDER BY id) AS mx, LISTAGG(n, ',') WITHIN GROUP (ORDER BY id) ls, COUNT(*) OVER (PARTITION BY id) c, SUM(a) OVER () FROM t",
			want: []string{"mx", "ls", "c", none}},
		{name: "a comment and a line break", body: "SELECT id -- the key\n , b /* x */ AS y, COUNT(*)/* c */n FROM t", want: []string{"id", "y", "n"}},
		{name: "a hint", body: "SELECT /*+ PARALLEL */ DISTINCT id FROM t", want: []string{"id"}},
		{name: "UNIQUE", body: "SELECT UNIQUE id, b FROM t", want: []string{"id", "b"}},
		{name: "UNIQUE and parentheses", body: "SELECT UNIQUE(id) FROM t", want: []string{"id"}},
		{name: "a column named unique", body: `SELECT unique, b FROM t`, want: []string{"unique", "b"}},
		{name: "the first branch", body: "SELECT id FROM t UNION ALL SELECT 2 FROM dual", want: []string{"id"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			columns, err := viewcolumns.Columns(test.body, "oracle")
			c.Assert(err, qt.IsNil)
			got := make([]string, len(columns))
			for position, column := range columns {
				got[position] = cmp.Or(column.Name, map[bool]string{true: none, false: doubt}[column.Unnamed])
			}
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestColumns_Words lists the words of an item, one of which is the name of its
// column where the query gives it one.
func TestColumns_Words(t *testing.T) {
	c := qt.New(t)

	columns, err := viewcolumns.Columns(`SELECT CASE WHEN a = 1 THEN 'b' END "Cc", x#y + 1, 1e3n FROM t`, "oracle")

	c.Assert(err, qt.IsNil)
	c.Assert(columns, qt.DeepEquals, []viewcolumns.Column{
		{Text: `CASE WHEN a = 1 THEN 'b' END "Cc"`, Name: `"Cc"`, Words: []string{"CASE", "WHEN", "a", "THEN", "END", `"Cc"`}},
		{Text: "x#y + 1", Unnamed: true, Words: []string{"x#y"}},
		{Text: "1e3n", Words: []string{"e3n", "n"}},
	})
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
