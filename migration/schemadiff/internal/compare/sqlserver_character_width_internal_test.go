package compare

// White-box testing required: SQL Server's portable type mapping and catalog
// type marker meet in a package-local comparison function.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
)

func TestPortableColumnTypeChange_KeepsSQLServerCharacterWidth(t *testing.T) {
	tests := []struct {
		name     string
		declared schemamodel.Field
		catalog  string
		want     string
	}{
		{name: "varchar to nvarchar", declared: schemamodel.Field{Type: "NVARCHAR(50)"}, catalog: "VARCHAR(50)", want: "VARCHAR(50) -> NVARCHAR(50)"},
		{name: "nvarchar to native varchar", declared: schemamodel.Field{Type: "VARCHAR(50)", TypeRawSQL: true}, catalog: "NVARCHAR(50)", want: "NVARCHAR(50) -> VARCHAR(50)"},
		{name: "portable varchar writes nvarchar", declared: schemamodel.Field{Type: "VARCHAR(50)"}, catalog: "NVARCHAR(50)"},
		{name: "same native varchar", declared: schemamodel.Field{Type: "VARCHAR(50)", TypeRawSQL: true}, catalog: "VARCHAR(50)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got := portableColumnTypeChange(test.declared, catalog.Column{TypeIsDeclaredText: true}, test.catalog, platform.SQLServer)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}
