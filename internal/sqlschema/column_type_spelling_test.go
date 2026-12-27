package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestRead_ColumnTypeSpelling holds that a column type reaches the plan as the
// file writes it. The comparison folds it on its own.
func TestRead_ColumnTypeSpelling(t *testing.T) {
	for _, test := range []struct{ dialect, declared, want string }{
		{"cockroachdb", "STRING(20)", "STRING(20)"},
		{"cockroachdb", "STRING[]", "STRING[]"},
		{"cockroachdb", "BYTES", "BYTES"},
		{"cockroachdb", "App.Mood", "App.Mood"},
		{"cockroachdb", "App.STRING", "App.STRING"},
		{"postgres", "STRING", "STRING"},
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
