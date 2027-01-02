package compare_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
)

func TestTableColumns_KeepsCharacterWidthDifferences(t *testing.T) {
	tests := []struct {
		name, dialect, declared, held string
		raw                           bool
		wantChange                    bool
	}{
		{name: "SQL Server byte to Unicode", dialect: platform.SQLServer, declared: "NVARCHAR(50)", held: "VARCHAR(50)", wantChange: true},
		{name: "SQL Server Unicode to native byte", dialect: platform.SQLServer, declared: "VARCHAR(50)", held: "NVARCHAR(50)", raw: true, wantChange: true},
		{name: "SQL Server portable varchar", dialect: platform.SQLServer, declared: "VARCHAR(50)", held: "NVARCHAR(50)"},
		{name: "Oracle bytes to characters", dialect: platform.Oracle, declared: "VARCHAR2(100 CHAR)", held: "VARCHAR2(100)", wantChange: true},
		{name: "Oracle characters to bytes", dialect: platform.Oracle, declared: "VARCHAR2(100)", held: "VARCHAR2(100 CHAR)", wantChange: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			desired := &schemamodel.Database{Fields: []schemamodel.Field{{
				StructName: "T", Name: "value", Type: test.declared, TypeRawSQL: test.raw, Nullable: true,
			}}}
			current := catalog.Table{Name: "t", Columns: []catalog.Column{{
				Name: "value", DataType: test.held, ColumnType: test.held, IsNullable: "YES",
				TypeIsDeclaredText: test.dialect == platform.SQLServer,
			}}}
			diff := on(c, test.dialect).table(c, schemamodel.Table{StructName: "T", Name: "t"}, current, desired)
			c.Assert(len(diff.ColumnsModified) > 0, qt.Equals, test.wantChange)
		})
	}
}
