package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// namesakes is a MySQL catalog whose table holds a CHECK, a foreign key and a
// UNIQUE under the name c1, which MySQL keeps apart. The foreign key stands on
// the index of the UNIQUE.
func namesakes() *catalog.Database {
	return &catalog.Database{
		Tables:  []catalog.Table{{Name: "children"}, {Name: "parents"}},
		Indexes: []catalog.Index{{Name: "c1", TableName: "children", Columns: []string{"a"}, IsUnique: true}},
		Constraints: []catalog.Constraint{
			{Name: "c1", TableName: "children", Type: "UNIQUE", ColumnNames: []string{"a"}},
			{Name: "c1", TableName: "children", Type: "FOREIGN KEY", ColumnNames: []string{"a"}, ForeignTable: new("parents")},
			{Name: "c1", TableName: "children", Type: "CHECK", CheckClause: new("a > 0")},
		},
	}
}

func compareNamesakes(c *qt.C, declared ...schemamodel.Constraint) *difftypes.SchemaDiff {
	c.Helper()
	opts := config.DefaultCompareOptions()
	opts.Dialect = platform.MySQL
	desired := &schemamodel.Database{
		Tables:      []schemamodel.Table{{StructName: "Children", Name: "children"}, {StructName: "Parents", Name: "parents"}},
		Constraints: declared,
	}
	return must.Must(schemadiff.CompareWithOptions(c.Context(), desired, namesakes(), opts, builtintest.Runtime()))
}

// A name does not order two constraints that share it, so the type does. The
// comparison reads them out of maps, and each run has to give the same diff.
func TestCompare_ConstraintsOfOneNameLeaveInOneOrder(t *testing.T) {
	c := qt.New(t)
	for range 30 {
		c.Assert(removedKinds(compareNamesakes(c).ConstraintsRemoved), qt.DeepEquals, []string{"c1 CHECK", "c1 FOREIGN KEY", "c1 UNIQUE"})
	}
}

// The index of a UNIQUE constraint stays with the constraint, also where a
// foreign key that leaves has its name and stands on it. Read as the index the
// server builds for the key, it is dropped beside a constraint that stays, and
// twice beside one that leaves.
func TestCompare_TheIndexOfAUniqueUnderAForeignKeysName(t *testing.T) {
	unique := schemamodel.Constraint{StructName: "Children", Name: "c1", Type: "UNIQUE", Table: "children", Columns: []string{"a"}}
	tests := []struct {
		name     string
		declared []schemamodel.Constraint
		want     []string
	}{
		{name: "the unique stays", declared: []schemamodel.Constraint{unique}, want: []string{"c1 CHECK", "c1 FOREIGN KEY"}},
		{name: "the unique leaves", want: []string{"c1 CHECK", "c1 FOREIGN KEY", "c1 UNIQUE"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			diff := compareNamesakes(c, test.declared...)

			c.Assert(removedKinds(diff.ConstraintsRemoved), qt.DeepEquals, test.want)
			c.Assert(diff.IndexesRemoved, qt.HasLen, 0)
		})
	}
}
