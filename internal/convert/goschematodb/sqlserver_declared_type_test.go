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
	return sqlServerFileRead(c, column, sqlschema.EngineTypeNames)
}

// sqlServerFileRead reads a SQL Server table declaring column n as column,
// with typeNames.
func sqlServerFileRead(c *qt.C, column string, typeNames sqlschema.TypeNames) schemamodel.Database {
	c.Helper()
	database, _, err := sqlschema.ReadWith(c.Context(),
		[]byte("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n "+column+");\n"), platform.SQLServer, nil,
		sqlschema.Options{Owners: sqlext.None(), TypeNames: typeNames})
	c.Assert(err, qt.IsNil)
	return database
}

// compareSQLServerFiles compares the file declaring to with the file
// declaring from, both read with typeNames, as a diff of two files does.
func compareSQLServerFiles(c *qt.C, from, to string, typeNames sqlschema.TypeNames) []string {
	c.Helper()
	runtime := must.Must(builtin.New())
	current := sqlServerFileRead(c, from, typeNames)
	desired := sqlServerFileRead(c, to, typeNames)
	converted, err := goschematodb.ToDBSchema(c.Context(), &current, platform.SQLServer, runtime)
	c.Assert(err, qt.IsNil)
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), &desired, converted,
		catalog.ServerInfo{Dialect: platform.SQLServer}, nil, runtime)
	c.Assert(err, qt.IsNil)
	var changes []string
	for _, table := range diff.TablesModified {
		for _, column := range table.ColumnsModified {
			changes = append(changes, column.ColumnName+": "+column.Changes["type"])
		}
	}
	return changes
}

// TestToDBSchema_PortableSQLServerFilesPlanTheTypeChange compares two files
// the native ptah reads in portable names. A portable timestamp is a
// DATETIME2 and rowversion is SQL Server's TIMESTAMP, so a change between the
// two is planned in both directions. Compared as a word with the folded
// rowversion, the declared timestamp matched it and the diff read synced
// (stokaro/ptah#7488).
func TestToDBSchema_PortableSQLServerFilesPlanTheTypeChange(t *testing.T) {
	tests := []struct {
		name, from, to, want string
	}{
		{name: "rowversion to timestamp", from: "rowversion", to: "timestamp NOT NULL", want: "n: timestamp -> datetime2"},
		{name: "timestamp to rowversion", from: "timestamp NOT NULL", to: "rowversion", want: "n: datetime2 -> timestamp"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			changes := compareSQLServerFiles(c, test.from, test.to, sqlschema.PortableTypeNames)

			c.Assert(changes, qt.DeepEquals, []string{test.want})
		})
	}
}

// TestToDBSchema_SQLServerSynonymsCompareAsTheirType compares a file that
// declares a type under a second name with a file that declares the type
// itself, in each direction and under both readings. The second name builds
// the same column, so nothing is planned.
func TestToDBSchema_SQLServerSynonymsCompareAsTheirType(t *testing.T) {
	tests := []struct {
		name, synonym, typeName string
		typeNames               sqlschema.TypeNames
	}{
		{name: "rowversion, engine names", synonym: "rowversion", typeName: "timestamp NOT NULL", typeNames: sqlschema.EngineTypeNames},
		{name: "national character varying", synonym: "national character varying(20) NULL", typeName: "nvarchar(20) NULL", typeNames: sqlschema.EngineTypeNames},
		{name: "national char", synonym: "national char(5) NULL", typeName: "nchar(5) NULL", typeNames: sqlschema.EngineTypeNames},
		{name: "char varying, engine names", synonym: "char varying(20) NULL", typeName: "varchar(20) NULL", typeNames: sqlschema.EngineTypeNames},
		{name: "char varying, portable names", synonym: "char varying(20) NULL", typeName: "varchar(20) NULL", typeNames: sqlschema.PortableTypeNames},
		{name: "binary varying", synonym: "binary varying(8) NULL", typeName: "varbinary(8) NULL", typeNames: sqlschema.EngineTypeNames},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(compareSQLServerFiles(c, test.synonym, test.typeName, test.typeNames), qt.HasLen, 0)
			c.Assert(compareSQLServerFiles(c, test.typeName, test.synonym, test.typeNames), qt.HasLen, 0)
		})
	}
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
