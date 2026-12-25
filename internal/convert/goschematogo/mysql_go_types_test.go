package goschematogo_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematogo"
)

// TestRender_MySQLColumnGoTypes pins the Go field types rendered for MySQL
// unsigned integers, tinyint variants, and BLOB variants, along with signed
// and non-integer controls.
//
// In MySQL, display widths sit between the base type and modifiers such as
// unsigned or zerofill (for example bigint(20) unsigned), and zerofill implies
// unsigned. tinyint(1) renders as int8 rather than bool because MySQL's display
// width does not restrict the column to 0 and 1.
func TestRender_MySQLColumnGoTypes(t *testing.T) {
	tests := []struct {
		name     string
		sqlType  string
		nullable bool
		wantDecl string
	}{
		// Unsigned integers
		{name: "bigint unsigned", sqlType: "bigint unsigned", wantDecl: "Val uint64 `json:\"val\"`"},
		{name: "bigint unsigned nullable", sqlType: "bigint unsigned", nullable: true, wantDecl: "Val *uint64 `json:\"val\"`"},
		{name: "bigint display width unsigned", sqlType: "bigint(20) unsigned", wantDecl: "Val uint64 `json:\"val\"`"},
		{name: "bigint unsigned zerofill", sqlType: "bigint(20) unsigned zerofill", wantDecl: "Val uint64 `json:\"val\"`"},
		{name: "bigint zerofill implies unsigned", sqlType: "bigint zerofill", wantDecl: "Val uint64 `json:\"val\"`"},
		{name: "uppercase bigint unsigned", sqlType: "BIGINT UNSIGNED", wantDecl: "Val uint64 `json:\"val\"`"},
		{name: "int unsigned", sqlType: "int unsigned", wantDecl: "Val uint `json:\"val\"`"},
		{name: "int unsigned nullable", sqlType: "int unsigned", nullable: true, wantDecl: "Val *uint `json:\"val\"`"},
		{name: "int display width unsigned", sqlType: "int(10) unsigned", wantDecl: "Val uint `json:\"val\"`"},
		{name: "int unsigned zerofill", sqlType: "int(10) unsigned zerofill", wantDecl: "Val uint `json:\"val\"`"},
		{name: "integer unsigned", sqlType: "integer unsigned", wantDecl: "Val uint `json:\"val\"`"},
		{name: "mediumint unsigned", sqlType: "mediumint unsigned", wantDecl: "Val uint `json:\"val\"`"},
		{name: "mediumint display width unsigned", sqlType: "mediumint(9) unsigned", wantDecl: "Val uint `json:\"val\"`"},
		{name: "smallint unsigned", sqlType: "smallint unsigned", wantDecl: "Val uint16 `json:\"val\"`"},
		{name: "smallint unsigned nullable", sqlType: "smallint unsigned", nullable: true, wantDecl: "Val *uint16 `json:\"val\"`"},
		{name: "smallint display width unsigned", sqlType: "smallint(5) unsigned", wantDecl: "Val uint16 `json:\"val\"`"},
		{name: "tinyint unsigned", sqlType: "tinyint unsigned", wantDecl: "Val uint8 `json:\"val\"`"},
		{name: "tinyint unsigned nullable", sqlType: "tinyint unsigned", nullable: true, wantDecl: "Val *uint8 `json:\"val\"`"},
		{name: "tinyint(1) unsigned", sqlType: "tinyint(1) unsigned", wantDecl: "Val uint8 `json:\"val\"`"},

		// Signed tinyint variants
		{name: "tinyint", sqlType: "tinyint", wantDecl: "Val int8 `json:\"val\"`"},
		{name: "tinyint nullable", sqlType: "tinyint", nullable: true, wantDecl: "Val *int8 `json:\"val\"`"},
		{name: "tinyint(1)", sqlType: "tinyint(1)", wantDecl: "Val int8 `json:\"val\"`"},
		{name: "tinyint(4)", sqlType: "tinyint(4)", wantDecl: "Val int8 `json:\"val\"`"},

		// BLOB family
		{name: "blob", sqlType: "blob", wantDecl: "Val []byte `json:\"val\"`"},
		{name: "tinyblob", sqlType: "tinyblob", wantDecl: "Val []byte `json:\"val\"`"},
		{name: "tinyblob nullable", sqlType: "tinyblob", nullable: true, wantDecl: "Val []byte `json:\"val\"`"},
		{name: "mediumblob", sqlType: "mediumblob", wantDecl: "Val []byte `json:\"val\"`"},
		{name: "mediumblob nullable", sqlType: "mediumblob", nullable: true, wantDecl: "Val []byte `json:\"val\"`"},
		{name: "longblob", sqlType: "longblob", wantDecl: "Val []byte `json:\"val\"`"},
		{name: "longblob nullable", sqlType: "longblob", nullable: true, wantDecl: "Val []byte `json:\"val\"`"},

		// Controls
		{name: "smallint", sqlType: "smallint", wantDecl: "Val int16 `json:\"val\"`"},
		{name: "mediumint", sqlType: "mediumint", nullable: true, wantDecl: "Val *int `json:\"val\"`"},
		{name: "int", sqlType: "int", wantDecl: "Val int `json:\"val\"`"},
		{name: "bigint", sqlType: "bigint", nullable: true, wantDecl: "Val *int64 `json:\"val\"`"},
		{name: "bool", sqlType: "bool", wantDecl: "Val bool `json:\"val\"`"},
		{name: "decimal unsigned stays string", sqlType: "decimal(10,2) unsigned", wantDecl: "Val string `json:\"val\"`"},
		{name: "float unsigned", sqlType: "float unsigned", wantDecl: "Val float64 `json:\"val\"`"},
		{name: "double unsigned", sqlType: "double unsigned", wantDecl: "Val float64 `json:\"val\"`"},
		{name: "timestamp precision with time zone", sqlType: "timestamp(6) with time zone", wantDecl: "Val time.Time `json:\"val\"`"},
		{name: "varchar", sqlType: "varchar(255)", wantDecl: "Val string `json:\"val\"`"},
		{name: "enum containing unsigned literal", sqlType: "enum('unsigned','x')", wantDecl: "Val string `json:\"val\"`"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := &schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "Probe", Name: "probes"}},
				Fields: []schemamodel.Field{{
					StructName: "Probe",
					FieldName:  "Val",
					Name:       "val",
					Type:       test.sqlType,
					Nullable:   test.nullable,
				}},
			}

			files, err := goschematogo.Render(c.Context(), db, goschematogo.Options{
				Annotations: builtintest.Annotations(),
				PackageName: "models",
				AddJSONTags: true,
				SingleFile:  true,
			})

			c.Assert(err, qt.IsNil)
			c.Assert(files, qt.HasLen, 1)
			c.Assert(string(files[0].Data), qt.Contains, test.wantDecl)
		})
	}
}
