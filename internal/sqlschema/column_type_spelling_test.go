package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// CockroachDB's built-in types keep their spelling in a plan. The same
// unquoted name can be a user-defined type on PostgreSQL.
func TestRead_ColumnTypeSpelling(t *testing.T) {
	for _, test := range []struct{ dialect, declared, want string }{
		{"cockroachdb", "STRING(20)", "STRING(20)"},
		{"cockroachdb", "STRING[]", "STRING[]"},
		{"cockroachdb", "BYTES", "BYTES"},
		{"cockroachdb", "App.Mood", "app.mood"},
		{"cockroachdb", "App.STRING", "app.string"},
		{"postgres", "STRING", "string"},
		{"postgres", `"Mood"`, `"Mood"`},
	} {
		t.Run(test.dialect+"/"+test.declared, func(t *testing.T) {
			c := qt.New(t)

			db := readModel(c, test.dialect, "CREATE TABLE t (v "+test.declared+");")

			c.Assert(db.Fields, qt.HasLen, 1)
			c.Assert(db.Fields[0].Type, qt.Equals, test.want)
		})
	}
}
