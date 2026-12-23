package builtin_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/schemaprep"
)

// TestGetOrderedCreateStatements_ATypeReadApartIsTheTypeOfItsText writes a
// column from a type text with an attribute behind it, and from the same text
// read apart as a comparison reads it. A plan writes a column from the second, so
// the two have to build one column: SQL Server's TEXT NOT NULL is a text column,
// while the bare name is an NVARCHAR(MAX).
func TestGetOrderedCreateStatements_ATypeReadApartIsTheTypeOfItsText(t *testing.T) {
	shared := []string{
		"INT", "INTEGER", "BIGINT", "BIGSERIAL", "VARCHAR(20)", "VARCHAR", "CHAR(3)", "TEXT", "BOOLEAN", "DATE",
		"TIMESTAMP", "DECIMAL(10,2)", "DOUBLE PRECISION", "REAL",
	}
	tests := []struct {
		dialect string
		types   []string
	}{
		{dialect: "mysql", types: []string{"INT UNSIGNED", "LONGTEXT", "ENUM('a','b')", "TINYINT(1)", "JSON"}},
		{dialect: "mariadb", types: []string{"INT UNSIGNED", "LONGTEXT", "ENUM('a','b')", "TINYINT(1)"}},
		{dialect: "postgres", types: []string{"SERIAL", "TIMESTAMPTZ", "JSONB", "INTEGER[]", "BYTEA"}},
		{dialect: "cockroachdb", types: []string{"SERIAL", "STRING", "INT8", "JSONB"}},
		{dialect: "yugabytedb", types: []string{"SERIAL", "TIMESTAMPTZ", "JSONB"}},
		{dialect: "sqlserver", types: []string{"SERIAL", "NVARCHAR(MAX)", "BIT", "DATETIME2", "XML", "BLOB"}},
		{dialect: "sqlite", types: []string{"SERIAL", "DATETIME", "BLOB", "ENUM('a','b')", "NUMERIC(10,2)"}},
	}
	for _, test := range tests {
		for _, typ := range append(test.types, shared...) {
			t.Run(test.dialect+" "+typ, func(t *testing.T) {
				c := qt.New(t)
				declared := schemamodel.Field{
					Name: "v", Type: "JSON", Nullable: true,
					Overrides: map[string]map[string]string{test.dialect: {"type": typ + " NOT NULL"}},
				}
				apart := schemaprep.ComparedFields([]schemamodel.Field{declared}, test.dialect, nil, nil)

				want, err := builtin.GetOrderedCreateStatements(serialTable(declared), test.dialect)
				c.Assert(err, qt.IsNil)
				got, err := builtin.GetOrderedCreateStatements(serialTable(apart[0]), test.dialect)

				c.Assert(err, qt.IsNil)
				c.Assert(apart[0].Nullable, qt.IsFalse)
				c.Assert(got, qt.DeepEquals, want)
			})
		}
	}
}
