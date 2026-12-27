package oracle_test

import (
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/oracle"
)

// longTextCatalog is accountTablesCatalog with a view and a CHECK whose texts
// are longer than 4000 bytes. As the server does, it answers a query that
// selects the VARCHAR2 copy of a text with the first 4000 bytes of it.
func longTextCatalog(body, condition string) dbtest.QueryHandler {
	return func(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
		selected, _, _ := strings.Cut(strings.ToLower(query), "from ")
		answer := func(text, short string) string {
			return map[bool]string{false: text, true: text[:4000]}[strings.Contains(selected, short)]
		}
		result, err := accountTablesCatalog(query, args)
		switch folded := strings.ToLower(query); {
		case strings.Contains(folded, "from all_views"):
			result.Rows = [][]driver.Value{{"LONG_V", answer(body, "text_vc")}}
		case strings.Contains(folded, "nvl(c.r_owner"):
			result.Rows = append(result.Rows, []driver.Value{"T2_CK", "C", "USER NAME", "T2", answer(condition, "search_condition_vc"), " ", " ", " ",
				"NOT DEFERRABLE", "IMMEDIATE", "ENABLED", "VALIDATED", "T1_ID", int64(1)})
		}
		return result, err
	}
}

// TestReader_ReadsALongTextWhole reads a view body and a CHECK condition
// longer than the 4000 bytes Oracle keeps of each in a VARCHAR2 column. Read
// cut, the view is replaced by every plan, and its rollback creates no view.
func TestReader_ReadsALongTextWhole(t *testing.T) {
	c := qt.New(t)
	body := "SELECT " + strings.Repeat("id + 1 - 1 AS some_column, ", 200) + "id FROM t1"
	condition := "t1_id IN (" + strings.Repeat("1000000, ", 500) + "2)"
	db := dbtest.Open(c, longTextCatalog(body, condition))

	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(read.Views, qt.HasLen, 1)
	c.Assert(read.Views[0].Body, qt.Equals, body)
	position := slices.IndexFunc(read.Constraints, func(constraint catalog.Constraint) bool { return constraint.Name == "T2_CK" })
	c.Assert(position >= 0, qt.IsTrue)
	c.Assert(read.Constraints[position].CheckClause, qt.DeepEquals, &condition)
}

// checkedViewCatalog is accountCatalog with a view for each way the catalog
// keeps a check option: with a name Oracle gave it, with one of the author's,
// and WITH READ ONLY beside them.
func checkedViewCatalog(query string, args []driver.NamedValue) (dbtest.QueryResult, error) {
	result, err := accountCatalog(query, args)
	switch folded := strings.ToLower(query); {
	case strings.Contains(folded, "from all_views"):
		result.Rows = [][]driver.Value{
			{"V", "SELECT id FROM t WHERE id > 0\nWITH CHECK OPTION"},
			{"W", "SELECT id FROM t WITH READ ONLY"},
			{"X", "SELECT id FROM t WITH CHECK OPTION"},
			{"Y", "SELECT id FROM t WITH CHECK OPTION"},
		}
	case strings.Contains(folded, "v.constraint_type = 'v'"):
		return dbtest.QueryResult{Columns: []string{"TABLE_NAME", "CONSTRAINT_NAME"}, Rows: [][]driver.Value{{"X", "X_CK"}, {"Y", "yCk"}}}, nil
	}
	return result, err
}

// TestReader_SplitsTheCheckOptionFromAView reads the check option Oracle keeps
// in the text of a view as the view's own, so the view compares equal to the
// declaration that created it. WITH READ ONLY has no place of its own in the
// model and stays in the body, and so does an option whose constraint the
// author named: the text leaves the name out, and the catalog keeps it.
func TestReader_SplitsTheCheckOptionFromAView(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, checkedViewCatalog)

	read, err := oracle.NewOracleReader(db.SQL, "APP").ReadSchemaContext(c.Context())

	c.Assert(err, qt.IsNil)
	c.Assert(read.Views, qt.DeepEquals, []catalog.View{
		{Name: "V", Body: "SELECT id FROM t WHERE id > 0", CheckOption: "CASCADED"},
		{Name: "W", Body: "SELECT id FROM t WITH READ ONLY"},
		{Name: "X", Body: "SELECT id FROM t WITH CHECK OPTION CONSTRAINT X_CK"},
		{Name: "Y", Body: `SELECT id FROM t WITH CHECK OPTION CONSTRAINT "yCk"`},
	})
}
