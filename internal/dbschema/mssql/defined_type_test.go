package mssql_test

import (
	"database/sql/driver"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dbschema/mssql"
)

func TestSQLServerDefinedTypes(t *testing.T) {
	c := qt.New(t)
	db := dbtest.Open(c, answeringMarked("typ.is_table_type,ISNULL(tt.is_memory_optimized", []string{"schema", "name", "table", "memory", "column", "type", "owner", "length", "precision", "scale", "nullable", "ordinal", "unsupported"},
		[]driver.Value{"dbo", "email", false, false, "", "nvarchar", nil, 640, 0, 0, true, 0, false},
		[]driver.Value{"dbo", "id_list", true, false, "id", "int", nil, 4, 10, 0, false, 1, false},
	))
	got, err := mssql.NewSQLServerReader(db.SQL, "dbo").ReadSchemaContext(t.Context())
	c.Assert(err, qt.IsNil)
	c.Assert(got.DefinedTypes, qt.HasLen, 2)
	c.Assert(got.DefinedTypes[0].Base, qt.Equals, "NVARCHAR(320)")
	c.Assert(got.DefinedTypes[0].Nullable, qt.IsTrue)
	c.Assert(got.DefinedTypes[1].PrimaryKey, qt.DeepEquals, []string{"id"})
	c.Assert(got.DefinedTypes[1].Columns, qt.HasLen, 1)
	c.Assert(got.DefinedTypes[1].Columns[0].Type, qt.Equals, "INT")
}
