package dbschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/dbschematogo"
)

// A read says which way each column of a key runs, so an ascending key states it
// too, on a target that reads the directions. A key of one column that the column's
// flag says all of stays there: the parts beside it add no second key to what is
// written from the model.
func TestConvertDBSchemaToGoSchema_AReadStatesItsKeyParts(t *testing.T) {
	tests := []struct {
		name, dialect, key string
		columns            []string
		held               []catalog.IndexPart
		wantKey            []string
		wantParts          []schemamodel.PrimaryKeyPart
	}{
		{name: "one column on MySQL", dialect: "mysql", key: "PRIMARY", columns: []string{"a"}, wantParts: []schemamodel.PrimaryKeyPart{{Name: "a"}}},
		{
			name: "two columns on MariaDB", dialect: "mariadb", key: "PRIMARY", columns: []string{"b", "a"},
			wantKey: []string{"b", "a"}, wantParts: []schemamodel.PrimaryKeyPart{{Name: "b"}, {Name: "a"}},
		},
		{
			name: "a descending column on SQL Server", dialect: "sqlserver", key: "k", columns: []string{"a", "b"},
			held:    []catalog.IndexPart{{Name: "a", Desc: true}, {Name: "b"}},
			wantKey: []string{"a", "b"}, wantParts: []schemamodel.PrimaryKeyPart{{Name: "a", Desc: true}, {Name: "b"}},
		},
		{name: "a target that reads no direction", dialect: "postgres", key: "t_pk", columns: []string{"a", "b"}, wantKey: []string{"a", "b"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			read := &catalog.Database{
				Tables:      []catalog.Table{{Name: "t", Columns: []catalog.Column{{Name: "a", DataType: "int"}, {Name: "b", DataType: "int"}}}},
				Constraints: []catalog.Constraint{{Name: test.key, TableName: "t", Type: "PRIMARY KEY", ColumnNames: test.columns, PrimaryKeyParts: test.held}},
			}

			model, err := dbschematogo.ConvertDBSchemaToGoSchema(c.Context(), read, test.dialect, builtintest.Runtime())

			c.Assert(err, qt.IsNil)
			c.Assert(model.Tables[0].PrimaryKey, qt.DeepEquals, test.wantKey)
			c.Assert(model.Tables[0].PrimaryKeyParts, qt.DeepEquals, test.wantParts)
		})
	}
}
