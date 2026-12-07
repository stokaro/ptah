package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlschema"
)

// TestRead_OracleAddList reads Oracle's ALTER TABLE ... ADD (element, ...)
// into the table's columns and constraints, as Oracle Free 23.26.4 adds them:
// a list of one column, of several, and of columns and constraints mixed. The
// columns follow the table's own, in the order the list states them.
func TestRead_OracleAddList(t *testing.T) {
	tests := []struct {
		name        string
		sql         string
		columns     map[string][]string
		constraints []string
	}{
		{
			name:    "one column",
			sql:     "CREATE TABLE t (x NUMBER);\nALTER TABLE t ADD (c NUMBER);\n",
			columns: map[string][]string{"t": {"x", "c"}},
		},
		{
			name:    "several columns",
			sql:     "CREATE TABLE t (x NUMBER);\nALTER TABLE t ADD (d NUMBER, e VARCHAR2(10) NOT NULL);\n",
			columns: map[string][]string{"t": {"x", "d", "e"}},
		},
		{
			name: "columns and constraints mixed",
			sql: "CREATE TABLE t (x NUMBER);\n" +
				"ALTER TABLE t ADD (CONSTRAINT t_ck CHECK (x > 0), f NUMBER, CONSTRAINT t_uq UNIQUE (f));\n",
			columns:     map[string][]string{"t": {"x", "f"}},
			constraints: []string{"t_ck", "t_uq"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte(test.sql), "oracle")

			c.Assert(err, qt.IsNil)
			c.Assert(columnsByName(database), qt.DeepEquals, test.columns)
			constraints := make([]string, 0, len(database.Constraints))
			for _, constraint := range database.Constraints {
				constraints = append(constraints, constraint.Name)
			}
			c.Assert(constraints, qt.DeepEquals, append(make([]string, 0), test.constraints...))
		})
	}
}
