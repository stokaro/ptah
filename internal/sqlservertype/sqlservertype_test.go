package sqlservertype_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/sqlservertype"
)

// TestMap holds the names the renderer rewrites, and the names it leaves alone.
func TestMap(t *testing.T) {
	tests := []struct {
		declared string
		want     string
	}{
		{"INTEGER", "INT"},
		{"int4", "INT"},
		{"serial", "INT"},
		{"BIGSERIAL", "BIGINT"},
		{"boolean", "BIT"},
		{"BOOL", "BIT"},
		{"text", "NVARCHAR(MAX)"},
		{"CITEXT", "NVARCHAR(MAX)"},
		{"varchar", "NVARCHAR"},
		{"varchar(50)", "NVARCHAR(50)"},
		{"character varying(50)", "NVARCHAR(50)"},
		{" VARCHAR(MAX) ", "NVARCHAR(MAX) "},
		{"char", "NCHAR"},
		{"char(5)", "NCHAR(5)"},
		{"CHARACTER(5)", "NCHAR(5)"},
		{"bytea", "VARBINARY(MAX)"},
		{"BLOB", "VARBINARY(MAX)"},
		{"double precision", "FLOAT"},
		{"timestamptz", "DATETIMEOFFSET"},
		{"timestamptz(3)", "DATETIMEOFFSET(3)"},
		{"timestamp with time zone", "DATETIMEOFFSET"},
		{"timestamp(3) with time zone", "DATETIMEOFFSET(3)"},
		{"TIMESTAMP ( 0 ) WITH TIME ZONE", "DATETIMEOFFSET(0)"},
		{"TIMESTAMP ( 3 ) WITH  TIME ZONE", "DATETIMEOFFSET(3)"},
		{"timestamp", "DATETIME2"},
		{"timestamp(3)", "DATETIME2(3)"},
		{"timestamp without time zone", "DATETIME2"},
		{"timestamp(3) without time zone", "DATETIME2(3)"},
		{"timestamp(3) with nonsense", "timestamp(3) with nonsense"},
		{"int", "int"},
		{"nvarchar(50)", "nvarchar(50)"},
		{"datetime2(3)", "datetime2(3)"},
		{"float", "float"},
		{"decimal(10,2)", "decimal(10,2)"},
	}
	for _, test := range tests {
		t.Run(test.declared, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.Map(test.declared), qt.Equals, test.want)
		})
	}
}

// TestDeclaration_AVerbatimTypeIsWrittenAsItStands holds the one form that is not a
// portable declaration: a type named for this target with sql() or read from a catalog.
func TestDeclaration_AVerbatimTypeIsWrittenAsItStands(t *testing.T) {
	tests := []struct {
		name     string
		declared string
		verbatim bool
		want     string
	}{
		{"a portable name", "varchar(50)", false, "NVARCHAR(50)"},
		{"the same name named for the target", "varchar(50)", true, "varchar(50)"},
		{"the server's own timestamp", "timestamp", true, "timestamp"},
		{"a verbatim type has its spaces taken off", " TEXT ", true, "TEXT"},
		{"a verbatim type with no text is mapped", "", true, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			declaration := sqlservertype.Declaration{Type: test.declared, Verbatim: test.verbatim}
			c.Assert(declaration.Rendered(), qt.Equals, test.want)
		})
	}
}

// TestServerBuilt_HappyPath holds the portable names the server also takes as its own.
func TestServerBuilt_HappyPath(t *testing.T) {
	tests := []struct {
		declared string
		want     string
	}{
		{"text", "text"},
		{"TEXT", "TEXT"},
		{"timestamp", "timestamp"},
		{"varchar", "VARCHAR"},
		{"varchar(50)", "VARCHAR(50)"},
		{"character varying(50)", "VARCHAR(50)"},
		{"char", "CHAR"},
		{"char(5)", "CHAR(5)"},
		{"character(5)", "CHAR(5)"},
	}
	for _, test := range tests {
		t.Run(test.declared, func(t *testing.T) {
			c := qt.New(t)
			built, named := sqlservertype.ServerBuilt(test.declared)
			c.Assert(named, qt.IsTrue)
			c.Assert(built, qt.Equals, test.want)
		})
	}
}

// TestServerBuilt_FailurePath holds the names that do not name a type of the server's
// own, so nothing a server built can match them by the word alone.
func TestServerBuilt_FailurePath(t *testing.T) {
	tests := []string{
		"boolean", "bool", "bytea", "blob", "citext", "timestamptz", "timestamp with time zone",
		"timestamp without time zone", "timestamp(3)", "text(10)", "integer", "double precision", "nvarchar(50)",
	}
	for _, declared := range tests {
		t.Run(declared, func(t *testing.T) {
			c := qt.New(t)
			_, named := sqlservertype.ServerBuilt(declared)
			c.Assert(named, qt.IsFalse)
		})
	}
}

// TestForeign_HappyPath holds the portable names SQL Server has no type of,
// each measured on SQL Server 2025 as a CREATE TABLE the server refuses, with
// the type a portable reading writes for it. A SQL schema file read in the
// server's own types refuses each, naming that type (stokaro/ptah#7372).
func TestForeign_HappyPath(t *testing.T) {
	tests := []struct {
		declared string
		want     string
	}{
		{"int4", "INT"},
		{"serial", "INT IDENTITY(1,1)"},
		{"BIGSERIAL", "BIGINT IDENTITY(1,1)"},
		{"smallserial", "SMALLINT IDENTITY(1,1)"},
		{"boolean", "BIT"},
		{"bool", "BIT"},
		{"citext", "NVARCHAR(MAX)"},
		{"bytea", "VARBINARY(MAX)"},
		{"blob", "VARBINARY(MAX)"},
		{"timestamptz", "DATETIMEOFFSET"},
		{"timestamptz(3)", "DATETIMEOFFSET(3)"},
		{"timestamp(3)", "DATETIME2(3)"},
		{"timestamp with time zone", "DATETIMEOFFSET"},
		{"timestamp without time zone", "DATETIME2"},
	}
	for _, test := range tests {
		t.Run(test.declared, func(t *testing.T) {
			c := qt.New(t)
			written, foreign := sqlservertype.Foreign(test.declared)
			c.Assert(foreign, qt.IsTrue)
			c.Assert(written, qt.Equals, test.want)
		})
	}
}

// TestForeign_FailurePath holds names that are types of the server's own,
// measured on SQL Server 2025 as a column the server builds, and a name
// neither the server nor the mapping knows, which may be a type the database
// declares and is left to the server.
func TestForeign_FailurePath(t *testing.T) {
	tests := []string{
		"integer", "double precision", "text", "varchar", "varchar(20)", "character varying(5)", "char", "character(5)",
		"timestamp", "TIMESTAMP", "rowversion", "sysname", "dec(5,1)", "nvarchar(20)", "dbo.phone",
	}
	for _, declared := range tests {
		t.Run(declared, func(t *testing.T) {
			c := qt.New(t)
			written, foreign := sqlservertype.Foreign(declared)
			c.Assert(foreign, qt.IsFalse)
			c.Assert(written, qt.Equals, "")
		})
	}
}

// TestBase holds what the comparison reads as a type's name.
func TestBase(t *testing.T) {
	tests := []struct {
		name string
		want string
	}{
		{"nvarchar(max)", "NVARCHAR"},
		{" VARCHAR (50) ", "VARCHAR"},
		{"double precision", "DOUBLE PRECISION"},
		{"DATETIME2", "DATETIME2"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.Base(test.name), qt.Equals, test.want)
		})
	}
}

// TestStored holds the names the catalog reports for a type with a second
// name, measured on SQL Server 2025, and a name it reports as written.
func TestStored(t *testing.T) {
	tests := []struct {
		typeName string
		want     string
	}{
		{"rowversion", "TIMESTAMP"},
		{"ROWVERSION", "TIMESTAMP"},
		{"sysname", "NVARCHAR(128)"},
		{"dec(5,1)", "DECIMAL(5,1)"},
		{"dec", "DECIMAL"},
		{"decimal(5,1)", "decimal(5,1)"},
		{"timestamp", "timestamp"},
	}
	for _, test := range tests {
		t.Run(test.typeName, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.Stored(test.typeName), qt.Equals, test.want)
		})
	}
}

// TestDeclaration_NotNullByDefault holds the declarations whose column the
// server builds NOT NULL unless it says NULL, measured on SQL Server 2025:
// rowversion, a timestamp named for the server, and sysname. A portable
// timestamp is DATETIME2, which takes the session's nullability.
func TestDeclaration_NotNullByDefault(t *testing.T) {
	tests := []struct {
		name        string
		declaration sqlservertype.Declaration
		want        bool
	}{
		{"rowversion", sqlservertype.Declaration{Type: "rowversion"}, true},
		{"a timestamp named for the server", sqlservertype.Declaration{Type: "timestamp", Verbatim: true}, true},
		{"sysname", sqlservertype.Declaration{Type: "sysname"}, true},
		{"a portable timestamp", sqlservertype.Declaration{Type: "timestamp"}, false},
		{"nvarchar(128)", sqlservertype.Declaration{Type: "nvarchar(128)", Verbatim: true}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(test.declaration.NotNullByDefault(), qt.Equals, test.want)
		})
	}
}

// TestBareLength_HappyPath holds the character and binary types declared
// with no length, each measured on SQL Server 2025 as a column of length 1.
func TestBareLength_HappyPath(t *testing.T) {
	for _, declared := range []string{
		"varchar", "VARCHAR", "char varying", "character varying", "nvarchar", "nchar varying",
		"varbinary", "binary varying", "char", "character", "nchar", "national char", "binary",
	} {
		t.Run(declared, func(t *testing.T) {
			c := qt.New(t)
			length, bare := sqlservertype.BareLength(declared)
			c.Assert(bare, qt.IsTrue)
			c.Assert(length, qt.Equals, 1)
		})
	}
}

// TestBareLength_FailurePath holds types that state a length, and types with
// no length to state.
func TestBareLength_FailurePath(t *testing.T) {
	for _, declared := range []string{"varchar(1)", "varchar(max)", "nchar(5)", "text", "ntext", "int", "NVARCHAR(MAX)"} {
		t.Run(declared, func(t *testing.T) {
			c := qt.New(t)
			length, bare := sqlservertype.BareLength(declared)
			c.Assert(bare, qt.IsFalse)
			c.Assert(length, qt.Equals, 0)
		})
	}
}
