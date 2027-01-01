package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/builtintest"
	"ptah.run/internal/sqlschema"
)

// PostgreSQL reads a query with an empty select list as one of no columns, so
// such a view depends on no column of its table, and a column can go.
func TestReadWith_DropsAColumnUnderAViewWithAnEmptySelectList(t *testing.T) {
	c := qt.New(t)
	document := `CREATE TABLE t (a int, b int);
CREATE VIEW v AS SELECT FROM t;
ALTER TABLE t DROP COLUMN b;`

	database, _, err := sqlschema.ReadWith(t.Context(), []byte(document), "postgres", nil,
		sqlschema.Options{Owners: builtintest.Runtime().SQL()})

	c.Assert(err, qt.IsNil)
	c.Assert(database.Views, qt.HasLen, 1)
	c.Assert(database.Fields, qt.HasLen, 1)
	c.Assert(database.Fields[0].Name, qt.Equals, "a")
}
