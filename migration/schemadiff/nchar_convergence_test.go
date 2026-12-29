package schemadiff_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

// A SQL schema declaring NCHAR converges with the catalog form the server
// reports after building that declaration.
func TestCompareNCharDeclaration_UsesTheCatalogForm(t *testing.T) {
	tests := []struct {
		dialect, declared, held, collation string
	}{
		{"postgres", "nchar(5)", "character(5)", ""},
		{"postgres", "national character(5)", "character(5)", ""},
		{"postgres", "national char(5)", "character(5)", ""},
		{"postgres", "national character varying(5)", "character varying(5)", ""},
		{"postgres", "national char varying(5)", "character varying(5)", ""},
		{"postgres", "nchar varying(5)", "character varying(5)", ""},
		{"yugabytedb", "national character varying(5)", "character varying(5)", ""},
		{"yugabytedb", "nchar(5)", "character(5)", ""},
		{"mysql", "nchar(5)", "char(5)", "utf8mb3_general_ci"},
		{"mariadb", "nchar(5)", "char(5)", "utf8mb3_uca1400_ai_ci"},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.declared, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			declared, _, err := sqlschema.ReadWith(c.Context(),
				[]byte("CREATE TABLE t (c "+test.declared+");"), test.dialect, nil,
				sqlschema.Options{Owners: runtime.SQL()})
			c.Assert(err, qt.IsNil)
			c.Assert(declared.Fields, qt.HasLen, 1)
			current, err := goschematodb.ToDBSchema(c.Context(), &declared, test.dialect, runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(current.Tables, qt.HasLen, 1)
			c.Assert(current.Tables[0].Columns, qt.HasLen, 1)
			column := &current.Tables[0].Columns[0]
			column.DataType, column.ColumnType = test.held, test.held
			column.IsNullable, column.EffectiveCollate = "YES", test.collation
			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &declared, current,
				catalog.ServerInfo{Dialect: test.dialect}, nil, runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 0)
			column.DataType = strings.Replace(test.held, "(5)", "(6)", 1)
			column.ColumnType = column.DataType
			changed, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &declared, current, catalog.ServerInfo{Dialect: test.dialect}, nil, runtime)
			c.Assert(err, qt.IsNil)
			c.Assert(changed.TablesModified, qt.HasLen, 1)
		})
	}
}
