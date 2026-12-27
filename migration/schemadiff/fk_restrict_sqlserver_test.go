package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/migration/schemadiff"
)

// TestCompare_ForeignKeyRestrictIsNoActionOnSQLServer keeps a key declared
// RESTRICT. T-SQL has no such word, so the key is created NO ACTION and reads
// back so. Told apart, the two dropped the key and added it on every run. An
// action the server has is still a change.
func TestCompare_ForeignKeyRestrictIsNoActionOnSQLServer(t *testing.T) {
	tests := []struct {
		name, declared, held string
		want                 []string
	}{
		{name: "RESTRICT beside NO ACTION", declared: "RESTRICT", held: "NO ACTION"},
		{name: "no action beside NO ACTION", held: "NO ACTION"},
		{name: "CASCADE beside NO ACTION", declared: "CASCADE", held: "NO ACTION", want: []string{"fk_export_file"}},
		{name: "RESTRICT beside CASCADE", declared: "RESTRICT", held: "CASCADE", want: []string{"fk_export_file"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff, err := schemadiff.CompareWithDialect(t.Context(), exportsSchema(test.declared), exportsDBSchema(test.held),
				platform.SQLServer, must.Must(builtin.New()))

			c.Assert(err, qt.IsNil)
			c.Assert(diff.ConstraintsAdded.Names(), qt.DeepEquals, test.want)
			c.Assert(diff.ConstraintsRemoved.Names(), qt.DeepEquals, test.want)
		})
	}
}
