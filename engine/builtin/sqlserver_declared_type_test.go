package builtin_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/engine/builtin"
	"ptah.run/internal/sqlschema"
)

// TestGetOrderedCreateStatements_SQLServerFileTypes renders the types a SQL
// file read for SQL Server declares. The file is written in SQL Server's own
// dialect, so each type means what SQL Server means by it: varchar(20) is the
// single-byte varchar, and text and timestamp are the server's TEXT and
// rowversion. Mapped as portable names, varchar(20) became NVARCHAR(20), a
// column of two bytes per character the author did not ask for
// (stokaro/ptah#7372). A file read without a dialect keeps the portable
// mapping.
func TestGetOrderedCreateStatements_SQLServerFileTypes(t *testing.T) {
	tests := []struct {
		name    string
		dialect string
		column  string
		want    string
	}{
		{name: "varchar", dialect: platform.SQLServer, column: "s varchar(20) NULL", want: "[s] varchar(20)"},
		{name: "char", dialect: platform.SQLServer, column: "s char(5) NULL", want: "[s] char(5)"},
		{name: "text", dialect: platform.SQLServer, column: "s text NULL", want: "[s] text"},
		{name: "timestamp", dialect: platform.SQLServer, column: "s timestamp NULL", want: "[s] timestamp"},
		{name: "nvarchar", dialect: platform.SQLServer, column: "s nvarchar(20) NULL", want: "[s] nvarchar(20)"},
		{name: "a portable file", dialect: "", column: "s varchar(20) NULL", want: "[s] NVARCHAR(20)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, _, err := sqlschema.Read([]byte("CREATE TABLE t (id int NOT NULL PRIMARY KEY, "+test.column+");\n"), test.dialect)
			c.Assert(err, qt.IsNil)

			statements, err := builtin.GetOrderedCreateStatements(&database, platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(strings.Join(statements, "\n"), qt.Contains, test.want)
		})
	}
}
