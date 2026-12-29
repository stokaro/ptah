package oracle

// White-box testing required: the column read is package-local and its
// projection is not reachable through an exported API.

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
)

func TestReadColumns_ObjectTypes(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(t, func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		result, err := answeringColumnCatalog(query, args)
		result.Rows[0][2] = "ADDRESS_T"
		result.Rows[1][2] = "Person"
		result.Rows[0][17] = "CRM"
		result.Rows[1][17], result.Rows[1][18] = "APP", "REF"
		return result, err
	})
	got, err := NewOracleReader(db.SQL, "APP").readColumns(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(got["CUSTOMERS"][0].DataType, qt.Equals, "crm.address_t")
	c.Assert(got["CUSTOMERS"][1].DataType, qt.Equals, `REF "Person"`)
}

// A column's comment is read from the catalog -- stokaro/ptah#2132.
//
// The renderer half landed in #2137: a table's comment and its columns' now
// reach the server as COMMENT ON statements instead of SQL line comments the
// server never reads. The reader still asked for neither, so a column's comment
// was not lost in rendering -- nothing carried it at all, and a replay produced
// a table whose columns explained nothing.
func TestReadColumns_CarriesAColumnComment(t *testing.T) {
	c := qt.New(t)

	db := dbtest.Open(t, answeringColumnCatalog)
	reader := &Reader{db: db.SQL, schema: "APP"}

	columns, err := reader.readColumns(t.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(columns["CUSTOMERS"], qt.HasLen, 2)
	c.Assert(columns["CUSTOMERS"][0].Comment, qt.Equals, "")
	c.Assert(columns["CUSTOMERS"][1].Comment, qt.Equals, "login address")
	c.Assert(columns["CUSTOMERS"][1].DataType, qt.Equals, "VARCHAR2(255 CHAR)")
}

// answeringColumnCatalog answers the column read, and refuses a projection that
// does not ask for what it returns.
//
// A fake that answers a fixed set of columns whatever the query selects cannot
// tell a reader that stopped asking for comments from one that still does: the
// mutation dropping the join survives against it.
func answeringColumnCatalog(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if err := requireColumnComments(query); err != nil {
		return dbtest.QueryResult{}, err
	}
	return dbtest.QueryResult{
		Columns: []string{
			"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "VECTOR_INFO", "CHAR_LENGTH", "CHAR_USED",
			"DATA_PRECISION", "DATA_SCALE", "NULLABLE", "COLUMN_ID",
			"IDENTITY_COLUMN", "VIRTUAL_COLUMN", "DATA_DEFAULT", "COMMENTS", "GENERATION_TYPE",
			"COLLATION", "DEFAULT_COLLATION", "DATA_TYPE_OWNER", "DATA_TYPE_MOD",
		},
		Rows: [][]driver.Value{
			{"CUSTOMERS", "ID", "NUMBER", nil, nil, nil, int64(10), int64(0), "N", int64(1), "YES", "NO", nil, nil, "BY DEFAULT", nil, nil, nil, nil},
			{"CUSTOMERS", "EMAIL", "VARCHAR2", nil, int64(255), "C", nil, nil, "N", int64(2), "NO", "NO", nil, "login address", nil, nil, nil, nil, nil},
		},
	}, nil
}

func requireColumnComments(query string) error {
	joined := contains(query, "all_col_comments") && contains(query, "cc.comments")
	if joined {
		return nil
	}
	return errUnaskedComments
}

var errUnaskedComments = errors.New("column query does not join all_col_comments")

func contains(haystack, needle string) bool {
	return strings.Contains(haystack, needle)
}
