package pglint_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/lintext"
	"ptah.run/dialect/postgres/pglint"
)

// alignmentFindings are the findings of design/column-alignment on a CREATE
// TABLE of columns.
func alignmentFindings(c *qt.C, statement string) []lintext.Finding {
	c.Helper()
	result, err := pglint.Service{}.CheckMigrations(c.Context(), lintext.CheckRequest{Target: lintext.Target{Name: "postgres"},
		Names: []string{"design/column-alignment"}, Files: []lintext.File{file("1.up.sql", true, statement+";\n")}})
	c.Assert(err, qt.IsNil)
	return result.Findings
}

// The rule reports an order that costs a row bytes another order does not, and
// says how many each takes. The sizes are the ones PostgreSQL 13 and 18 have in
// pg_type; integration/column_alignment_lint_live_test.go reads them back.
func TestService_CheckMigrations_ColumnAlignment(t *testing.T) {
	for _, test := range []struct {
		name, statement, declared, aligned string
	}{
		{"integer and bigint in turn", "CREATE TABLE t (a int, b bigint, c int, d bigint)", "32", "24"},
		{"boolean and bigint in turn", "CREATE TABLE t (a boolean NOT NULL, b bigint, c boolean DEFAULT (1 > 0), d bigint)", "32", "24"},
		{"text beside them", "CREATE TABLE t (a boolean, b bigint, title text, c boolean, d bigint)", "32", "18"},
		{"one boolean ahead of a time, with text", "CREATE TABLE t (id uuid, active boolean, created_at timestamptz, name text)", "32", "25"},
		{"a modifier, a constraint and a key of the table",
			"CREATE TABLE IF NOT EXISTS app.t (a real, b timestamp(3) with time zone, n numeric(10, 2), c date, d float, CONSTRAINT k PRIMARY KEY (a, b), CHECK (a > 0))", "32", "24"},
		{"a type whose modifier is a word", "CREATE TABLE t (a boolean, b geometry(Point,4326), c bigint, d boolean, e bigint)", "32", "24"},
		{"a type whose modifier is one word", "CREATE TABLE t (a boolean, b geography(Point), c bigint, d boolean, e bigint)", "32", "24"},
		{"a negative scale", "CREATE TABLE t (a boolean, b numeric(10,-2) NOT NULL, c bigint, d boolean, e bigint)", "32", "18"},
		{"an enum among them", "CREATE TABLE t (a boolean, b bigint, state app.status, c boolean, d bigint, e boolean, f bigint)", "48", "32"},
		{"a virtual generated column between them", "CREATE TABLE t (a int, b bigint, g int GENERATED ALWAYS AS (a + 1) VIRTUAL, c int, d bigint)", "32", "24"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(alignmentFindings(c, test.statement), qt.DeepEquals, []lintext.Finding{{Name: "design/column-alignment",
				Message: "the fixed-size columns take " + test.declared + " bytes of each row in this order and " + test.aligned + " with the widest alignment first; " +
					"in a large table, place 8-byte columns such as bigint and timestamptz first, then 4-byte ones such as integer and date, then the rest"}})
		})
	}
}

// An order that costs nothing is not reported: a uuid starts at any byte, one
// gap at the end of a row that is rounded up to 8 bytes takes no more space, and
// a type the statement only names can fill the gap. Nor is the 4 bytes an
// integer ahead of a time costs beside text. A table that gets columns from
// elsewhere is not judged.
func TestService_CheckMigrations_ColumnAlignmentThatCostsNothing(t *testing.T) {
	for _, test := range []struct{ name, statement string }{
		{"boolean and uuid", "CREATE TABLE t (active boolean NOT NULL, external_id uuid NOT NULL)"},
		{"boolean and bigint", "CREATE TABLE t (a boolean, b bigint)"},
		{"integer pairs", "CREATE TABLE t (a int, b int, c bigint, d int, e int, f bigint)"},
		{"an identity, a name and a time", "CREATE TABLE t (id serial PRIMARY KEY, name text, created_at timestamptz DEFAULT now())"},
		{"the widest first", "CREATE TABLE t (a bigint, b bigint, c int, d boolean, e boolean)"},
		{"a char of a length", "CREATE TABLE t (a char(1), b bigint, c char(1), d bigint)"},
		{"an array", "CREATE TABLE t (a boolean[], b bigint, c boolean[], d bigint)"},
		{"an enum that fills the gap", "CREATE TABLE t (a int, e status, b bigint, c int, f status, d bigint)"},
		{"columns of a parent", "CREATE TABLE t (a int, b bigint, c int, d bigint) INHERITS (p)"},
		{"columns of another table", "CREATE TABLE t (a int, b bigint, LIKE other, c int, d bigint)"},
		{"a partition", "CREATE TABLE t PARTITION OF p FOR VALUES FROM (1) TO (2)"},
		{"a query", "CREATE TABLE t AS SELECT 1 AS a, (2::bigint) AS b"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(alignmentFindings(c, test.statement), qt.HasLen, 0)
		})
	}
}
