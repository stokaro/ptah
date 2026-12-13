package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/core/sqlext"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
)

// TestGetOrderedCreateStatements_SQLServerFileTypeNames renders the types a
// SQL file read for SQL Server declares, under each reading a caller selects.
// Read in the server's own types, as ptah-compat reads a file, each type means
// what SQL Server means by it: varchar(20) is the single-byte varchar, and
// text and timestamp are the server's TEXT and rowversion. Mapped as portable
// names there, varchar(20) became NVARCHAR(20), a column of two bytes per
// character the author did not ask for (stokaro/ptah#7372). Read as portable
// names, as the native ptah reads a file, the mapping stands.
func TestGetOrderedCreateStatements_SQLServerFileTypeNames(t *testing.T) {
	tests := []struct {
		name      string
		typeNames sqlschema.TypeNames
		column    string
		want      string
	}{
		{name: "varchar", typeNames: sqlschema.EngineTypeNames, column: "s varchar(20) NULL", want: "[s] varchar(20)"},
		{name: "char", typeNames: sqlschema.EngineTypeNames, column: "s char(5) NULL", want: "[s] char(5)"},
		{name: "text", typeNames: sqlschema.EngineTypeNames, column: "s text NULL", want: "[s] text"},
		{name: "timestamp", typeNames: sqlschema.EngineTypeNames, column: "s timestamp NULL", want: "[s] timestamp"},
		{name: "nvarchar", typeNames: sqlschema.EngineTypeNames, column: "s nvarchar(20) NULL", want: "[s] nvarchar(20)"},
		{name: "portable varchar", typeNames: sqlschema.PortableTypeNames, column: "s varchar(20) NULL", want: "[s] NVARCHAR(20)"},
		{name: "portable timestamp", typeNames: sqlschema.PortableTypeNames, column: "s timestamp NULL", want: "[s] DATETIME2"},
		{name: "portable boolean", typeNames: sqlschema.PortableTypeNames, column: "s boolean NULL", want: "[s] BIT"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			document := []byte("CREATE TABLE t (id int NOT NULL PRIMARY KEY, " + test.column + ");\n")
			database, _, err := sqlschema.ReadWith(c.Context(), document, platform.SQLServer, nil,
				sqlschema.Options{Owners: sqlext.None(), TypeNames: test.typeNames})
			c.Assert(err, qt.IsNil)

			statements, err := builtin.GetOrderedCreateStatements(&database, platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Contains, test.want)
		})
	}
}
