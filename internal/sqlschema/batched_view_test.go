package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlschema"
)

// TestRead_BatchedView reads a view that a batch separator ends, written with
// no semicolon, as the same view written with one. SQL Server's tools send the
// batch without its GO line, so the server stores the query alone. Read with
// the separator in its body, the view never matched the body the server
// reports, and every plan created it again.
func TestRead_BatchedView(t *testing.T) {
	rows := []struct {
		name      string
		dialect   string
		document  string
		qualified string
	}{
		{
			name:      "SQL Server: a view ended by GO",
			dialect:   platform.SQLServer,
			document:  "CREATE TABLE t (id int)\nGO\nCREATE VIEW v AS SELECT id FROM t\nGO\n",
			qualified: "CREATE TABLE t (id int);\nGO\nCREATE VIEW v AS SELECT id FROM t;\nGO\n",
		},
		{
			name:      "SQL Server: a view ended by GO with a count",
			dialect:   platform.SQLServer,
			document:  "CREATE TABLE t (id int)\nGO\nCREATE VIEW v AS SELECT id FROM t\nGO 1\n",
			qualified: "CREATE TABLE t (id int);\nCREATE VIEW v AS SELECT id FROM t;\n",
		},
		{
			name:      "SQL Server: a column named go, not alone on its line, stays in the view",
			dialect:   platform.SQLServer,
			document:  "CREATE TABLE t (go int)\nGO\nCREATE VIEW v AS SELECT go\nFROM t\nGO\n",
			qualified: "CREATE TABLE t (go int);\nCREATE VIEW v AS SELECT go\nFROM t;\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			want, _, err := sqlschema.Read([]byte(row.qualified), row.dialect)
			c.Assert(err, qt.IsNil)

			got, _, err := sqlschema.Read([]byte(row.document), row.dialect)

			c.Assert(err, qt.IsNil)
			c.Assert(got.Views, qt.HasLen, 1)
			c.Assert(got, qt.DeepEquals, want)
		})
	}
}
