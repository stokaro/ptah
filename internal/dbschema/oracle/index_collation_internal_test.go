package oracle

// White-box testing required: the index read is package-local and its
// projection is not reachable through an exported API without a live Oracle
// server. The live read is covered by integration/oracle_column_collation_live_test.go.

import (
	"database/sql/driver"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
)

// held are the visible columns of table T. A compares with BINARY_CI, B with
// none, U with the one a character column that names none reads, and TZ has a
// time zone.
var held = map[string]map[string]keyColumn{
	"T": {"A": {collation: "BINARY_CI"}, "B": {}, "U": {collation: "USING_NLS_COMP"}, "TZ": {timeZone: true}, "TOTAL": {}},
}

// An index over a column with a collation is listed under a hidden column, and
// the read has to name the column the declaration names. Without the name the
// index matches no declaration and every plan replaces it.
func TestReadIndexColumns_NamesTheColumnOfACollatedKey(t *testing.T) {
	c := qt.New(t)

	db := dbtest.Open(t, answeringIndexCatalog)
	reader := &Reader{db: db.SQL, schema: "APP"}

	parts, err := reader.readIndexColumns(t.Context(), held)

	c.Assert(err, qt.IsNil)
	names := func(index string) []string {
		var got []string
		for _, part := range parts[index] {
			got = append(got, part.Name)
		}
		return got
	}
	c.Assert(names("CX_A"), qt.DeepEquals, []string{"A"})
	c.Assert(names("CX_AB"), qt.DeepEquals, []string{"A", "B"})
	c.Assert(names("CX_B"), qt.DeepEquals, []string{"B"})
	c.Assert(names("CX_DESC_B"), qt.DeepEquals, []string{"B"})
	c.Assert(parts["CX_DESC_B"][0].Desc, qt.IsTrue)
	c.Assert(names("CX_FN"), qt.DeepEquals, []string{""})
	c.Assert(parts["CX_FN"][0].Expr, qt.Equals, `UPPER("B")`)
}

// A descending key is listed under a hidden column whose expression is the
// column's name in quotes. The key is the column's own, so the read names the
// column, and an expression that only starts and ends with a name stays one. So
// does an ascending key whose expression the server reduced to a column.
func TestReadIndexColumns_NamesTheColumnOfADescendingKey(t *testing.T) {
	c := qt.New(t)

	db := dbtest.Open(t, answeringIndexCatalog)
	reader := &Reader{db: db.SQL, schema: "APP"}

	parts, err := reader.readIndexColumns(t.Context(), held)

	c.Assert(err, qt.IsNil)
	c.Assert(parts["CX_DESC"], qt.DeepEquals, []catalog.IndexPart{
		{Name: "mixed Case", Desc: true},
		{Expr: `"A"||"B"`, Desc: true},
		{Expr: `"A"`},
	})
}

// A key over a TIMESTAMP WITH TIME ZONE column is listed as SYS_EXTRACT_UTC of
// it, and one over an expression by the virtual column that has it. The key is
// the column's, and the read keeps the expression for a declaration that states
// it. The same call over another column is a function-based key, and so is one
// listed by the name of an extended statistic. Measured on Oracle 23.26.4.
func TestReadIndexColumns_NamesTheColumnBehindAnExpression(t *testing.T) {
	c := qt.New(t)

	db := dbtest.Open(t, answeringIndexCatalog)
	reader := &Reader{db: db.SQL, schema: "APP"}

	parts, err := reader.readIndexColumns(t.Context(), held)

	c.Assert(err, qt.IsNil)
	c.Assert(parts["CX_TZ"], qt.DeepEquals, []catalog.IndexPart{
		{Name: "TZ", StoredExpr: `SYS_EXTRACT_UTC("TZ")`, Desc: true},
		{Expr: `SYS_EXTRACT_UTC("B")`},
	})
	c.Assert(parts["CX_VC"], qt.DeepEquals, []catalog.IndexPart{
		{Name: "TOTAL", StoredExpr: `"PRICE"*"QTY"`},
		{Name: "HIDDEN_VC", StoredExpr: `"A"+7`},
		{Expr: `LOWER("B")`},
	})
	c.Assert(parts["CX_A"], qt.DeepEquals, []catalog.IndexPart{{Name: "A", StoredExpr: `NLSSORT("A",'nls_sort=''BINARY_CI''')`}})
}

// A user-written NLSSORT over a column that holds another collation lists the
// same expression as the key over a collated column. Mapping it to the column
// would read it as a plain index and hide the function from the comparison, so
// only a column that holds the sort the key applies is mapped.
func TestReadIndexColumns_KeepsAnNLSSortOverAColumnWithAnotherCollation(t *testing.T) {
	c := qt.New(t)

	db := dbtest.Open(t, answeringIndexCatalog)
	reader := &Reader{db: db.SQL, schema: "APP"}

	parts, err := reader.readIndexColumns(t.Context(), held)

	c.Assert(err, qt.IsNil)
	c.Assert(parts["NS_USER"], qt.HasLen, 1)
	c.Assert(parts["NS_USER"][0].Name, qt.Equals, "")
	c.Assert(parts["NS_USER"][0].Expr, qt.Equals, `NLSSORT("B",'nls_sort=''binary_ci''')`)
	c.Assert(parts["NS_OTHER"], qt.HasLen, 1)
	c.Assert(parts["NS_OTHER"][0].Name, qt.Equals, "")
	c.Assert(parts["NS_OTHER"][0].Expr, qt.Equals, `NLSSORT("A",'nls_sort=''BINARY_AI''')`)
}

// answeringIndexCatalog answers the key parts of nine indexes, and refuses a
// projection that does not read the expression of a key part.
func answeringIndexCatalog(query string, _ []driver.NamedValue) (dbtest.QueryResult, error) {
	if !contains(query, "all_ind_expressions") || !contains(query, "ie.column_expression") {
		return dbtest.QueryResult{}, errUnaskedExpression
	}
	sortKey := `NLSSORT("A",'nls_sort=''BINARY_CI''')`
	return dbtest.QueryResult{
		Columns: []string{"INDEX_NAME", "TABLE_NAME", "COLUMN_NAME", "DESCEND", "COLUMN_POSITION", "COLUMN_EXPRESSION"},
		Rows: [][]driver.Value{
			{"CX_A", "T", "SYS_NC00004$", "ASC", int64(1), sortKey},
			{"CX_DESC", "T", "SYS_NC00010$", "DESC", int64(1), `"mixed Case"`},
			{"CX_DESC", "T", "SYS_NC00011$", "DESC", int64(2), `"A"||"B"`},
			{"CX_DESC", "T", "SYS_NC00012$", "ASC", int64(3), `"A"`},
			{"CX_AB", "T", "SYS_NC00004$", "ASC", int64(1), sortKey},
			{"CX_AB", "T", "B", "ASC", int64(2), nil},
			{"CX_B", "T", "B", "ASC", int64(1), nil},
			{"CX_DESC_B", "T", "SYS_NC00005$", "DESC", int64(1), `"B"`},
			{"CX_FN", "T", "SYS_NC00006$", "ASC", int64(1), `UPPER("B")`},
			{"NS_USER", "T", "SYS_NC00007$", "ASC", int64(1), `NLSSORT("B",'nls_sort=''binary_ci''')`},
			{"NS_OTHER", "T", "SYS_NC00008$", "ASC", int64(1), `NLSSORT("A",'nls_sort=''BINARY_AI''')`},
			{"CX_TZ", "T", "SYS_NC00013$", "DESC", int64(1), `SYS_EXTRACT_UTC("TZ")`},
			{"CX_TZ", "T", "SYS_NC00014$", "ASC", int64(2), `SYS_EXTRACT_UTC("B")`},
			{"CX_VC", "T", "TOTAL", "ASC", int64(1), `"PRICE"*"QTY"`},
			{"CX_VC", "T", "HIDDEN_VC", "ASC", int64(2), `"A"+7`},
			{"CX_VC", "T", "SYS_STUIMASO#RFVN8JIS755RGVSMA", "ASC", int64(3), `LOWER("B")`},
		},
	}, nil
}

var errUnaskedExpression = errors.New("index column query does not read all_ind_expressions")
