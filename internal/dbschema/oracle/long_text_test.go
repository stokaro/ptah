package oracle_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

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
	checks := make(map[string]string)
	for _, constraint := range read.Constraints {
		if constraint.CheckClause != nil {
			checks[constraint.Name] = *constraint.CheckClause
		}
	}
	c.Assert(checks, qt.DeepEquals, map[string]string{"T2_CK": condition})
}
