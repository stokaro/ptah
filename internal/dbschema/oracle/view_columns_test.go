package oracle_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/oracle"
)

// namedViewCatalog answers a read of an account that holds one view with query
// as its text and columns as its columns.
func namedViewCatalog(query string, columns ...string) dbtest.QueryHandler {
	return namedViewCatalogOf("from all_views", query, columns...)
}

// namedViewCatalogOf is namedViewCatalog with the view in the answer to the query
// that holds clause.
func namedViewCatalogOf(clause, query string, columns ...string) dbtest.QueryHandler {
	return func(statement string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		folded := strings.ToLower(statement)
		switch {
		case strings.Contains(folded, clause):
			return dbtest.QueryResult{Columns: []string{"VIEW_NAME", "TEXT"}, Rows: [][]driver.Value{{"V", query}}}, nil
		case strings.Contains(folded, "from all_tab_cols vc"):
			result := dbtest.QueryResult{Columns: []string{"TABLE_NAME", "COLUMN_NAME"}}
			for _, column := range columns {
				result.Rows = append(result.Rows, []driver.Value{"V", column})
			}
			return result, nil
		}
		return accountCatalog("", nil)
	}
}

// TestReader_ViewColumnNames reads the query of a view with the names its
// columns have. ALL_VIEWS leaves the column list of the statement out. The
// queries and the columns are what Oracle 23.26.4 holds.
func TestReader_ViewColumnNames(t *testing.T) {
	tests := []struct {
		name, query string
		columns     []string
		want        string
	}{
		{name: "a column list", query: "SELECT id, b FROM t", columns: []string{"X", "Y"}, want: "SELECT id AS X, b AS Y FROM t"},
		{name: "an expression without an alias", query: "SELECT SUM(b) FROM t", columns: []string{"TOTAL"}, want: "SELECT SUM(b) AS TOTAL FROM t"},
		{name: "a name in quotes", query: "SELECT id FROM t", columns: []string{"Q q"}, want: `SELECT id AS "Q q" FROM t`},
		{name: "a star the server wrote out", query: `SELECT "ID","B" FROM t`, columns: []string{"P", "Q"}, want: `SELECT "ID" AS P, "B" AS Q FROM t`},
		{name: "a set operation", query: "SELECT id FROM t UNION ALL SELECT 2 FROM dual", columns: []string{"N"}, want: "SELECT id AS N FROM t UNION ALL SELECT 2 FROM dual"},
		{name: "a WITH clause", query: "WITH w AS (SELECT id FROM t) SELECT id FROM w", columns: []string{"K"}, want: "WITH w AS (SELECT id FROM t) SELECT id AS K FROM w"},
		{name: "a column in parentheses", query: "SELECT (id), +b FROM t", columns: []string{"ID", "B"}, want: "SELECT (id), +b FROM t"},
		{name: "a step into a document", query: "SELECT t.js.a.b FROM t t", columns: []string{"A"}, want: "SELECT t.js.a.b FROM t t"},
		{name: "another name for a step into a document", query: "SELECT t.js.a.b FROM t t", columns: []string{"C"}, want: "SELECT t.js.a.b AS C FROM t t"},
		{name: "names of the query", query: `SELECT id, b AS bb, "mC", t.d FROM t`, columns: []string{"ID", "BB", "mC", "D"}, want: `SELECT id, b AS bb, "mC", t.d FROM t`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(c, namedViewCatalog(test.query, test.columns...))

			read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(read.Views, qt.HasLen, 1)
			c.Assert(read.Views[0].Body, qt.Equals, test.want)
			c.Assert(read.UnmodeledObjects, qt.HasLen, 0)
		})
	}
}

// TestReader_MaterializedViewColumnNames reads the query of a materialized view.
// Oracle names an expression without an alias itself, by its text, and such a
// name is not the author's: written into the query, it made each plan drop and
// create the view. Measured on 23.26.4.
func TestReader_MaterializedViewColumnNames(t *testing.T) {
	const long = "SELECT NVL(b, 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'), NVL(b, 'q \"x\" y') FROM t"
	tests := []struct {
		name, query string
		columns     []string
		want        string
	}{
		{name: "the text of an expression", query: "SELECT id, COUNT(*), CASE WHEN b = 'x' THEN 1 END FROM t", columns: []string{"ID", "COUNT(*)", "CASEWHENB='X'THEN1END"},
			want: "SELECT id, COUNT(*), CASE WHEN b = 'x' THEN 1 END FROM t"},
		{name: "the start of a long text, and a number", query: long, columns: []string{"NVL(B,'AAAAAAAAAAAAAAAAAAAAAA", "COL$2"}, want: long},
		{name: "white space in front of the cut", query: "SELECT NVL(b, 'a text that is longer than the name of a column') FROM t", columns: []string{"NVL(B,'ATEXTTHATISLONGER"},
			want: "SELECT NVL(b, 'a text that is longer than the name of a column') FROM t"},
		{name: "a shorter start of the text", query: "SELECT UPPER(b) || LOWER(b) || INITCAP(b) FROM t", columns: []string{"UPPER(B)||LOWER(B)||INIT"},
			want: `SELECT UPPER(b) || LOWER(b) || INITCAP(b) AS "UPPER(B)||LOWER(B)||INIT" FROM t`},
		{name: "a column list", query: "SELECT id, COUNT(*) FROM t", columns: []string{"P", "Q"}, want: "SELECT id AS P, COUNT(*) AS Q FROM t"},
		{name: "a name the text starts with", query: "SELECT b + 1 FROM t", columns: []string{"B"}, want: "SELECT b + 1 AS B FROM t"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.Open(c, namedViewCatalogOf("m.mview_name, m.query", test.query, test.columns...))

			read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

			c.Assert(err, qt.IsNil)
			c.Assert(read.MatViews, qt.HasLen, 1)
			c.Assert(read.MatViews[0].Body, qt.Equals, test.want)
		})
	}
}

// TestReader_ViewColumnNamesItCannotWrite keeps the query of a view whose names
// have no place in it, and names the view.
func TestReader_ViewColumnNamesItCannotWrite(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, namedViewCatalog("SELECT * FROM t", "X", "Y"))

	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(read.Views[0].Body, qt.Equals, "SELECT * FROM t")
	c.Assert(read.UnmodeledObjects, qt.HasLen, 1)
	c.Assert(read.UnmodeledObjects[0].Kind+" "+read.UnmodeledObjects[0].Name+" "+read.UnmodeledObjects[0].PropertyOf, qt.Equals, "view column list V view")
	c.Assert(read.UnmodeledObjects[0].Reason, qt.Contains, "creates the view without them")
}
