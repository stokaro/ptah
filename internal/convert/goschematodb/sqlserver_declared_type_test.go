package goschematodb_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlext"
	"ptah.run/engine/builtin"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/schemadiff"
)

// sqlServerFileOf reads a SQL Server table declaring column n as column,
// in the server's own type names, as ptah-compat reads a schema file.
func sqlServerFileOf(c *qt.C, column string) schemamodel.Database {
	c.Helper()
	database, _, err := sqlschema.ReadWith(c.Context(),
		[]byte("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n "+column+");\n"), platform.SQLServer, nil,
		sqlschema.Options{Owners: sqlext.None(), TypeNames: sqlschema.EngineTypeNames})
	c.Assert(err, qt.IsNil)
	return database
}

// TestToDBSchema_SQLServerFilesCompareAsEngineTypes compares two SQL Server
// files read in the server's own type names, the comparison ptah-compat
// schema diff makes between two files: the current file is converted to a
// catalog, and each of its columns keeps the mark that its type is the
// engine's own. Without the mark the converted varchar(20) read as the
// portable name the renderer writes as NVARCHAR(20), and a change between
// varchar(20) and nvarchar(20), text and nvarchar(max), or timestamp and
// datetime2 was planned in one direction only (stokaro/ptah#7372).
func TestToDBSchema_SQLServerFilesCompareAsEngineTypes(t *testing.T) {
	tests := []struct {
		name, from, to string
	}{
		{name: "varchar to nvarchar", from: "varchar(20) NULL", to: "nvarchar(20) NULL"},
		{name: "nvarchar to varchar", from: "nvarchar(20) NULL", to: "varchar(20) NULL"},
		{name: "text to nvarchar(max)", from: "text NULL", to: "nvarchar(max) NULL"},
		{name: "nvarchar(max) to text", from: "nvarchar(max) NULL", to: "text NULL"},
		{name: "timestamp to datetime2", from: "timestamp NOT NULL", to: "datetime2 NOT NULL"},
		{name: "datetime2 to timestamp", from: "datetime2 NOT NULL", to: "timestamp NOT NULL"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			current := sqlServerFileOf(c, test.from)
			desired := sqlServerFileOf(c, test.to)
			converted, err := goschematodb.ToDBSchema(c.Context(), &current, platform.SQLServer, runtime)
			c.Assert(err, qt.IsNil)

			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &desired, converted,
				catalog.ServerInfo{Dialect: platform.SQLServer}, nil, runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified, qt.HasLen, 1)
			c.Assert(diff.TablesModified[0].ColumnsModified[0].ColumnName, qt.Equals, "n")
			c.Assert(diff.TablesModified[0].ColumnsModified[0].Changes["type"], qt.Not(qt.Equals), "")
		})
	}
}

// TestToDBSchema_SQLServerFileComparedWithItself compares a SQL
// Server file with itself through the same conversion, so the mark the
// conversion keeps plans nothing on its own.
func TestToDBSchema_SQLServerFileComparedWithItself(t *testing.T) {
	columns := []string{"varchar(20) NULL", "nvarchar(20) NULL", "text NULL", "timestamp NOT NULL", "rowversion NOT NULL"}
	for _, column := range columns {
		t.Run(column, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			current := sqlServerFileOf(c, column)
			desired := sqlServerFileOf(c, column)
			converted, err := goschematodb.ToDBSchema(c.Context(), &current, platform.SQLServer, runtime)
			c.Assert(err, qt.IsNil)

			diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &desired, converted,
				catalog.ServerInfo{Dialect: platform.SQLServer}, nil, runtime)

			c.Assert(err, qt.IsNil)
			c.Assert(diff.TablesModified, qt.HasLen, 0)
		})
	}
}
