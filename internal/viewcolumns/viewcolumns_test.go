package viewcolumns_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/viewcolumns"
)

// TestWithAliases_HappyPath pins the rewrite for the select lists a view body
// actually carries.
//
// A comma inside a call, a string, a quoted identifier or a subquery is not a
// select-item separator, and a FROM inside one of those does not end the list.
// Splitting on either would alias the author's columns under the wrong names,
// which nothing downstream could report.
func TestWithAliases_HappyPath(t *testing.T) {
	rows := []struct {
		name  string
		body  string
		names []string
		want  string
	}{
		{
			name:  "two plain columns",
			body:  "SELECT id, label FROM t",
			names: []string{"ident", "title"},
			want:  "SELECT id AS ident, label AS title FROM t",
		},
		{
			name:  "a call whose arguments carry commas",
			body:  "SELECT coalesce(a, b, c), d FROM t",
			names: []string{"first", "second"},
			want:  "SELECT coalesce(a, b, c) AS first, d AS second FROM t",
		},
		{
			name:  "a string holding a comma and the word from",
			body:  "SELECT 'a, from b' , x FROM t",
			names: []string{"lit", "x"},
			want:  "SELECT 'a, from b' AS lit, x AS x FROM t",
		},
		{
			name:  "a subquery holding its own FROM",
			body:  "SELECT (SELECT max(v) FROM u), y FROM t",
			names: []string{"top", "y"},
			want:  "SELECT (SELECT max(v) FROM u) AS top, y AS y FROM t",
		},
		{
			name:  "no relation at all",
			body:  "SELECT 1, 2",
			names: []string{"one", "two"},
			want:  "SELECT 1 AS one, 2 AS two",
		},
		{
			name:  "DISTINCT right before a parenthesis",
			body:  "SELECT DISTINCT(a), (b) FROM t",
			names: []string{"x", "y"},
			want:  "SELECT DISTINCT(a) AS x, (b) AS y FROM t",
		},
		{
			name:  "SELECT UNIQUE",
			body:  "SELECT UNIQUE a, UNIQUE.b FROM t",
			names: []string{"x", "y"},
			want:  "SELECT UNIQUE a AS x, UNIQUE.b AS y FROM t",
		},
		{
			name:  "SELECT and a parenthesis",
			body:  "SELECT(a) FROM t",
			names: []string{"x"},
			want:  "SELECT (a) AS x FROM t",
		},
		{
			name:  "SELECT DISTINCT",
			body:  "SELECT DISTINCT a, b FROM t",
			names: []string{"x", "y"},
			want:  "SELECT DISTINCT a AS x, b AS y FROM t",
		},
		{
			name:  "an item that already carries its alias",
			body:  "SELECT id AS ident, label FROM t",
			names: []string{"ident", "title"},
			want:  "SELECT id AS ident, label AS title FROM t",
		},
		{
			name:  "declared names replace explicit aliases",
			body:  "SELECT name AS shown, id FROM t",
			names: []string{"label", "key"},
			want:  "SELECT name AS label, id AS key FROM t",
		},
		{
			name:  "an AS inside a cast does not name the select item",
			body:  "SELECT CAST(id AS text) AS old_name, label FROM t",
			names: []string{"key", "name"},
			want:  "SELECT CAST(id AS text) AS key, label AS name FROM t",
		},
		{
			name:  "quoted aliases with spaces and escaped quotes",
			body:  `SELECT name AS "old label", id AS "old""key" FROM t`,
			names: []string{`"new label"`, `"new key"`},
			want:  `SELECT name AS "new label", id AS "new key" FROM t`,
		},
		{
			name:  "OpenMeter casts and literals already have aliases",
			body:  `SELECT NULL::timestamptz AS "base_intent_deleted_at", 'credit_purchase' AS "type" FROM charge_credit_purchases`,
			names: []string{`"type"`, `"base_intent_deleted_at"`},
			want:  `SELECT NULL::timestamptz AS "type", 'credit_purchase' AS "base_intent_deleted_at" FROM charge_credit_purchases`,
		},
		{
			name:  "a quoted identifier holding a comma",
			body:  `SELECT "a,b", c FROM t`,
			names: []string{"weird", "c"},
			want:  `SELECT "a,b" AS weird, c AS c FROM t`,
		},
		{
			name:  "the first branch of a set operation names the columns",
			body:  "SELECT 1 UNION ALL SELECT 2",
			names: []string{"n"},
			want:  "SELECT 1 AS n UNION ALL SELECT 2",
		},
		{
			name:  "a set operation whose second branch alone reads a relation",
			body:  "SELECT 1 UNION ALL SELECT a FROM t",
			names: []string{"n"},
			want:  "SELECT 1 AS n UNION ALL SELECT a FROM t",
		},
		{
			name:  "WHERE without FROM",
			body:  "SELECT 1 WHERE true",
			names: []string{"n"},
			want:  "SELECT 1 AS n WHERE true",
		},
		{
			name:  "IS DISTINCT FROM is a comparison",
			body:  "SELECT a IS DISTINCT FROM b, c FROM t",
			names: []string{"n", "m"},
			want:  "SELECT a IS DISTINCT FROM b AS n, c AS m FROM t",
		},
		{
			name:  "an ordered-set aggregate",
			body:  "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY a) FILTER (WHERE a > 0), b FROM t",
			names: []string{"n", "m"},
			want:  "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY a) FILTER (WHERE a > 0) AS n, b AS m FROM t",
		},
		{
			name:  "a column named like a clause",
			body:  `SELECT t.offset, "from" FROM t`,
			names: []string{"n", "m"},
			want:  `SELECT t.offset AS n, "from" AS m FROM t`,
		},
		{
			name:  "a line comment after each item",
			body:  "SELECT a, -- first, FROM\n b -- second\n FROM t",
			names: []string{"n", "m"},
			want:  "SELECT a AS n, -- first, FROM\n b AS m -- second\n FROM t",
		},
		{
			name:  "a line comment before the separator",
			body:  "SELECT 1 -- first\n, 2",
			names: []string{"n", "m"},
			want:  "SELECT 1 AS n -- first\n, 2 AS m",
		},
		{
			name:  "a comment between an expression and its alias",
			body:  "SELECT a /* the old name */ AS b, c FROM t",
			names: []string{"n", "m"},
			want:  "SELECT a AS n, c AS m FROM t",
		},
		{
			name:  "aliases without AS",
			body:  `SELECT a foo, b "Bar", f(x) baz, 1 one, CASE WHEN a THEN b END cased FROM t`,
			names: []string{"n", "m", "k", "i", "j"},
			want:  "SELECT a AS n, b AS m, f(x) AS k, 1 AS i, CASE WHEN a THEN b END AS j FROM t",
		},
		{
			name:  "expressions whose last words are no alias",
			body:  "SELECT a::double precision, INTERVAL '1' DAY, b IS NULL, a AND b, c COLLATE \"C\", d AT TIME ZONE z, e::timestamp with time zone FROM t",
			names: []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7"},
			want: "SELECT a::double precision AS n1, INTERVAL '1' DAY AS n2, b IS NULL AS n3, a AND b AS n4, c COLLATE \"C\" AS n5, " +
				"d AT TIME ZONE z AS n6, e::timestamp with time zone AS n7 FROM t",
		},
		{
			name:  "the same expressions with an alias of their own",
			body:  "SELECT a::double precision x, INTERVAL '1' DAY y, b IS NULL z, d AT TIME ZONE z w, sum(v) OVER win total, a OPERATOR(pg_catalog.+) b FROM t WINDOW win AS ()",
			names: []string{"n1", "n2", "n4", "n5", "n6", "n7"},
			want: "SELECT a::double precision AS n1, INTERVAL '1' DAY AS n2, b IS NULL AS n4, d AT TIME ZONE z AS n5, sum(v) OVER win AS n6, " +
				"a OPERATOR(pg_catalog.+) b AS n7 FROM t WINDOW win AS ()",
		},
		{
			name:  "DISTINCT ON",
			body:  "SELECT DISTINCT ON (a, b) a, c foo FROM t",
			names: []string{"n", "m"},
			want:  "SELECT DISTINCT ON (a, b) a AS n, c AS m FROM t",
		},
		{
			name:  "a dollar-quoted string that holds a clause",
			body:  "SELECT $$ FROM, x $$, b FROM t",
			names: []string{"n", "m"},
			want:  "SELECT $$ FROM, x $$ AS n, b AS m FROM t",
		},
		{
			name:  "no columns declared leaves the body alone",
			body:  "SELECT id, label FROM t",
			names: nil,
			want:  "SELECT id, label FROM t",
		},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := viewcolumns.WithAliases(row.body, "postgres", row.names)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.Equals, row.want)
		})
	}
}

// TestWithAliases_FailurePath pins that a body the splitter cannot read is
// refused rather than rewritten.
//
// A wrong split gives the author's columns the wrong names, and the view the
// server ends up holding is the one nobody declared. A refusal costs an error
// message; the alternative costs a wrong view nothing reports.
func TestWithAliases_FailurePath(t *testing.T) {
	rows := []struct {
		name  string
		body  string
		names []string
	}{
		{name: "fewer items than columns", body: "SELECT a FROM t", names: []string{"x", "y"}},
		{name: "more items than columns", body: "SELECT a, b, c FROM t", names: []string{"x", "y"}},
		{name: "a star nobody can count", body: "SELECT * FROM t", names: []string{"x", "y"}},
		{name: "a lone star given one name", body: "SELECT * FROM t", names: []string{"x"}},
		{name: "a qualified star given one name", body: "SELECT t.* FROM t", names: []string{"x"}},
		{name: "not a select at all", body: "TABLE t", names: []string{"x"}},
		{name: "an empty name", body: "SELECT a FROM t", names: []string{"  "}},
		{name: "unreadable existing alias", body: "SELECT a AS old + extra FROM t", names: []string{"x"}},
		{name: "three operands in a row", body: "SELECT a b c FROM t", names: []string{"x"}},
		{name: "a value where an alias would stand", body: "SELECT a NULL FROM t", names: []string{"x"}},
		{name: "a parenthesis that is not closed", body: "SELECT f(a FROM t", names: []string{"x"}},
		{name: "an empty item", body: "SELECT a, FROM t", names: []string{"x", "y"}},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := viewcolumns.WithAliases(row.body, "postgres", row.names)

			c.Assert(err, qt.ErrorIs, viewcolumns.ErrUnreadableSelectList)
			c.Assert(got, qt.Equals, "")
		})
	}
}
