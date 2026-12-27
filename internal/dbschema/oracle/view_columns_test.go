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
	return func(statement string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
		folded := strings.ToLower(statement)
		switch {
		case strings.Contains(folded, "from all_views"):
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
