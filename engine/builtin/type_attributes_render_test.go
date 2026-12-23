package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/schemaprep"
)

// TestGetOrderedCreateStatements_ATypeReadApartIsTheTypeOfItsText writes a
// column from a type text with an attribute behind it, and from the same text
// read apart as a comparison reads it. A plan changes a column from the second,
// so the two have to build one column: SQL Server's TEXT NOT NULL is a text
// column and MySQL's SERIAL NOT NULL a bigint unsigned, while the bare names are
// an NVARCHAR(MAX) and an INT.
func TestGetOrderedCreateStatements_ATypeReadApartIsTheTypeOfItsText(t *testing.T) {
	shared := []string{
		"INT", "INTEGER", "BIGINT", "SERIAL", "BIGSERIAL", "VARCHAR(20)", "VARCHAR", "CHAR(3)", "TEXT", "BOOLEAN", "DATE",
		"TIMESTAMP", "DECIMAL(10,2)", "DOUBLE PRECISION", "REAL",
	}
	tests := []struct {
		dialect string
		types   []string
	}{
		{dialect: "mysql", types: []string{"INT UNSIGNED", "LONGTEXT", "ENUM('a','b')", "TINYINT(1)", "JSON"}},
		{dialect: "mariadb", types: []string{"INT UNSIGNED", "LONGTEXT", "ENUM('a','b')", "TINYINT(1)"}},
		{dialect: "postgres", types: []string{"TIMESTAMPTZ", "JSONB", "INTEGER[]", "BYTEA"}},
		{dialect: "cockroachdb", types: []string{"STRING", "INT8", "JSONB"}},
		{dialect: "yugabytedb", types: []string{"TIMESTAMPTZ", "JSONB"}},
		{dialect: "sqlserver", types: []string{"NVARCHAR(MAX)", "BIT", "DATETIME2", "XML", "BLOB"}},
		{dialect: "sqlite", types: []string{"DATETIME", "BLOB", "ENUM('a','b')", "NUMERIC(10,2)"}},
	}
	for _, test := range tests {
		for _, typ := range append(test.types, shared...) {
			t.Run(test.dialect+" "+typ, func(t *testing.T) {
				c := qt.New(t)
				described, found := platform.Lookup(test.dialect)
				c.Assert(found, qt.IsTrue)
				declared := schemamodel.Field{Name: "v", Type: typ + " NOT NULL", Nullable: true}
				apart := schemaprep.WithTypeAttributes(declared, test.dialect, described.Comparison.TypeAttributes, nil)

				want, err := builtin.GetOrderedCreateStatements(serialTable(declared), test.dialect)
				c.Assert(err, qt.IsNil)
				got, err := builtin.GetOrderedCreateStatements(serialTable(apart), test.dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(apart.Type, qt.Equals, typ)
				c.Assert(got, qt.DeepEquals, want)
			})
		}
	}
}
