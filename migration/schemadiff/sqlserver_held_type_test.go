package schemadiff_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/schemadiff"
)

// TestCompareSQLServerHeldType_HappyPath holds the type a SQL Server column
// holds, which the planner reads to choose a remedy, to the type the column
// was written as: a portable name on the current side of a comparison of two
// files is the type the renderer writes for it, NVARCHAR(MAX) for text, and a
// read of a server holds the catalog's type. Taken as the word, a portable
// text reads as TEXT, which reaches image through varchar(max), and the remedy
// would store ? for each character of the Unicode text the code page lacks.
func TestCompareSQLServerHeldType_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		held     catalog.Column
		declared string
		want     string
	}{
		{name: "a portable text in a file", held: catalog.Column{DataType: "text", ColumnType: "text"},
			declared: "image", want: "NVARCHAR(MAX)"},
		{name: "a portable varchar in a file", held: catalog.Column{DataType: "varchar", ColumnType: "varchar(10)"},
			declared: "image", want: "NVARCHAR(10)"},
		{name: "a server's text", held: catalog.Column{DataType: "text", ColumnType: "text", TypeIsDeclaredText: true},
			declared: "image", want: "text"},
		{name: "a server's nvarchar", held: catalog.Column{DataType: "nvarchar", ColumnType: "nvarchar(max)", TypeIsDeclaredText: true},
			declared: "image", want: "nvarchar(max)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			held := test.held
			held.Name, held.IsNullable = "c", "YES"
			current := &catalog.Database{Tables: []catalog.Table{{Name: "t", Type: "BASE TABLE", Columns: []catalog.Column{held}}}}
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields: []schemamodel.Field{{StructName: "T", Name: "c", Type: test.declared, Nullable: true, TypeIsDeclaredText: true}},
			}

			diff, err := schemadiff.CompareWithDialect(c.Context(), desired, current, "sqlserver", builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].PreviousType, qt.Equals, test.want)
		})
	}
}

func TestCompareSQLServerCatalogTypeNames(t *testing.T) {
	for _, test := range []struct{ base, held, declared string }{
		{"app.PhoneNumber", "app.PhoneNumber", "app.PhoneNumber"},
		{"VECTOR", "VECTOR(1536)", "vector(1536)"},
	} {
		t.Run(test.declared, func(t *testing.T) {
			c := qt.New(t)
			column := catalog.Column{Name: "c", IsNullable: "YES", DataType: test.base, ColumnType: test.held, TypeIsDeclaredText: true}
			current := &catalog.Database{Tables: []catalog.Table{{Name: "t", Type: "BASE TABLE", Columns: []catalog.Column{column}}}}
			desired := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "T", Name: "t"}},
				Fields: []schemamodel.Field{{StructName: "T", Name: "c", Type: test.declared, Nullable: true, TypeIsDeclaredText: true}},
			}
			diff, err := schemadiff.CompareWithDialect(t.Context(), desired, current, "sqlserver", builtintest.Runtime())
			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 0)
		})
	}
}
