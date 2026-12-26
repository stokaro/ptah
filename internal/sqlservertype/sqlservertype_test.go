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
		"timestamp", "TIMESTAMP", "timestamp without time zone", "timestamp(3)", "text(10)", "integer", "double precision", "nvarchar(50)",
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
		{"character varying(20)", "VARCHAR(20)"},
		{"char varying(20)", "VARCHAR(20)"},
		{"character(5)", "CHAR(5)"},
		{"national character varying(20)", "NVARCHAR(20)"},
		{"NATIONAL  CHAR VARYING(max)", "NVARCHAR(max)"},
		{"nchar varying(20)", "NVARCHAR(20)"},
		{"national character(5)", "NCHAR(5)"},
		{"national char", "NCHAR"},
		{"national text", "NTEXT"},
		{"binary varying(8)", "VARBINARY(8)"},
		{"varchar(20)", "varchar(20)"},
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

// TestCutsToOne_HappyPath names the conversions to a one-character or
// one-byte column that SQL Server 2025 stores cut, with no error.
func TestCutsToOne_HappyPath(t *testing.T) {
	tests := []struct{ held, declared string }{
		{"int", "varchar"}, {"SMALLINT", "char"}, {"tinyint", "character varying"},
		{"date", "varchar"}, {"DATETIME2(7)", "nchar"}, {"time(3)", "nvarchar"}, {"datetimeoffset", "char"},
		{"varbinary(10)", "nvarchar"}, {"binary(4)", "nchar"},
		{"int", "varbinary"}, {"bigint", "binary"}, {"decimal(10,2)", "varbinary"}, {"float", "binary"},
		{"money", "varbinary"}, {"uniqueidentifier", "binary"},
	}
	for _, test := range tests {
		t.Run(test.held+" under "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.CutsToOne(test.held, test.declared), qt.IsTrue)
		})
	}
}

// TestCutsToOne_FailurePath names the conversions the server refuses loudly
// when a value does not fit, and bit, which always fits.
func TestCutsToOne_FailurePath(t *testing.T) {
	tests := []struct{ held, declared string }{
		{"bit", "varchar"}, {"bit", "varbinary"}, {"bigint", "varchar"}, {"int", "nvarchar"},
		{"decimal(10,2)", "char"}, {"float", "varchar"}, {"money", "nchar"}, {"uniqueidentifier", "varchar"},
		{"date", "varbinary"}, {"varchar(10)", "varchar"}, {"varbinary(10)", "varchar"}, {"xml", "nvarchar"},
	}
	for _, test := range tests {
		t.Run(test.held+" under "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.CutsToOne(test.held, test.declared), qt.IsFalse)
		})
	}
}

// TestTimeTextLength_HappyPath pins the length of the longest text SQL Server
// 2025 writes for each date and time type under an ALTER COLUMN to
// varchar(50), in any of its languages: a datetime is 19 characters in English
// and up to 25 in Bulgarian.
func TestTimeTextLength_HappyPath(t *testing.T) {
	tests := []struct {
		typeName string
		want     int
	}{
		{"date", 10}, {"TIME", 16}, {"time(0)", 8}, {"time(3)", 12}, {"datetime2", 27}, {"DATETIME2(0)", 19},
		{"datetime2(3)", 23}, {"datetimeoffset", 34}, {"datetimeoffset(0)", 26}, {"datetime", 25}, {"smalldatetime", 25},
	}
	for _, test := range tests {
		t.Run(test.typeName, func(t *testing.T) {
			c := qt.New(t)
			got, isTime := sqlservertype.TimeTextLength(test.typeName)
			c.Assert(isTime, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestTimeTextLength_FailurePath answers false for a type that is not a date
// or a time, and for a precision that is not a number.
func TestTimeTextLength_FailurePath(t *testing.T) {
	for _, typeName := range []string{"int", "varchar(10)", "datetime2(x)"} {
		t.Run(typeName, func(t *testing.T) {
			c := qt.New(t)
			got, isTime := sqlservertype.TimeTextLength(typeName)
			c.Assert(isTime, qt.IsFalse)
			c.Assert(got, qt.Equals, 0)
		})
	}
}

// TestCharacterLength_HappyPath reads the declared length of a character
// type, national or not.
func TestCharacterLength_HappyPath(t *testing.T) {
	tests := []struct {
		typeName string
		want     int
	}{{"varchar(4)", 4}, {"NVARCHAR( 26 )", 26}, {"char(25)", 25}, {"national character varying(3)", 3}}
	for _, test := range tests {
		t.Run(test.typeName, func(t *testing.T) {
			c := qt.New(t)
			got, sized := sqlservertype.CharacterLength(test.typeName)
			c.Assert(sized, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestCharacterLength_FailurePath answers false for max, a bare type and a
// type that is not a character type.
func TestCharacterLength_FailurePath(t *testing.T) {
	for _, typeName := range []string{"varchar(max)", "varchar", "varbinary(10)", "int"} {
		t.Run(typeName, func(t *testing.T) {
			c := qt.New(t)
			got, sized := sqlservertype.CharacterLength(typeName)
			c.Assert(sized, qt.IsFalse)
			c.Assert(got, qt.Equals, 0)
		})
	}
}

// TestNumberTextLength_HappyPath pins the length of the longest text SQL
// Server 2025 writes for an int, smallint or tinyint under an ALTER COLUMN to
// a char or varchar type, where a shorter column stores * with no error.
func TestNumberTextLength_HappyPath(t *testing.T) {
	tests := []struct {
		held     string
		declared string
		want     int
	}{
		{"int", "varchar(3)", 11},
		{"INTEGER", "char(10)", 11},
		{"smallint", "varchar(5)", 6},
		{"tinyint", "CHAR(2)", 3},
		{"int", "varchar(max)", 11},
	}
	for _, test := range tests {
		t.Run(test.held+" to "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			got, cuts := sqlservertype.NumberTextLength(test.held, test.declared)
			c.Assert(cuts, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestNumberTextLength_FailurePath answers false where SQL Server refuses a
// value that does not fit rather than storing *: a national character type,
// and a bigint, a decimal, a float or money under a char or varchar type. A
// type that is not a character type answers false too.
func TestNumberTextLength_FailurePath(t *testing.T) {
	tests := []struct {
		held     string
		declared string
	}{
		{"int", "nvarchar(3)"},
		{"smallint", "nchar(3)"},
		{"bigint", "varchar(3)"},
		{"decimal(8,2)", "varchar(3)"},
		{"float", "varchar(3)"},
		{"money", "char(3)"},
		{"int", "bigint"},
		{"date", "varchar(3)"},
	}
	for _, test := range tests {
		t.Run(test.held+" to "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			got, cuts := sqlservertype.NumberTextLength(test.held, test.declared)
			c.Assert(cuts, qt.IsFalse)
			c.Assert(got, qt.Equals, 0)
		})
	}
}

// TestRowversion_HappyPath holds both names of a rowversion: the catalog
// reports it as TIMESTAMP.
func TestRowversion_HappyPath(t *testing.T) {
	for _, typeName := range []string{"rowversion", "ROWVERSION", "timestamp", "TIMESTAMP"} {
		t.Run(typeName, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.Rowversion(typeName), qt.IsTrue)
		})
	}
}

// TestRowversion_FailurePath holds the types a portable timestamp writes, a
// portable timestamp with a precision, which SQL Server refuses as a
// rowversion width with Msg 2716, and a binary type of the same width, none of
// them a rowversion.
func TestRowversion_FailurePath(t *testing.T) {
	for _, typeName := range []string{"datetime2", "DATETIME2(3)", "datetimeoffset", "timestamp(6)", "TIMESTAMP(3)", "binary(8)", "varbinary(8)"} {
		t.Run(typeName, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.Rowversion(typeName), qt.IsFalse)
		})
	}
}

// TestTextInSessionLanguage_HappyPath holds a datetime and a smalldatetime
// under char and varchar, whose text is in the session's language and whose
// bytes are the database's code page's.
func TestTextInSessionLanguage_HappyPath(t *testing.T) {
	tests := []struct{ held, declared string }{
		{"datetime", "varchar(25)"}, {"DATETIME", "char(34)"}, {"smalldatetime", "varchar(max)"}, {"datetime", "character varying(40)"},
	}
	for _, test := range tests {
		t.Run(test.held+" under "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.TextInSessionLanguage(test.held, test.declared), qt.IsTrue)
		})
	}
}

// TestTextInSessionLanguage_FailurePath holds the pairs whose text does not
// depend on the session: a national type counts characters, and the other
// time types write digits alone.
func TestTextInSessionLanguage_FailurePath(t *testing.T) {
	tests := []struct{ held, declared string }{
		{"datetime", "nvarchar(25)"}, {"smalldatetime", "nchar(25)"}, {"datetime2(7)", "varchar(27)"}, {"date", "varchar(10)"},
		{"int", "varchar(11)"}, {"datetime", "text"},
	}
	for _, test := range tests {
		t.Run(test.held+" under "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.TextInSessionLanguage(test.held, test.declared), qt.IsFalse)
		})
	}
}

// TestNumberByteLength_HappyPath holds the bytes each integer is stored in.
func TestNumberByteLength_HappyPath(t *testing.T) {
	tests := []struct {
		held string
		want int
	}{{"tinyint", 1}, {"SMALLINT", 2}, {"int", 4}, {"integer", 4}, {"BIGINT", 8}}
	for _, test := range tests {
		t.Run(test.held, func(t *testing.T) {
			c := qt.New(t)
			got, ok := sqlservertype.NumberByteLength(test.held)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestNumberByteLength_FailurePath holds types that are no integer.
func TestNumberByteLength_FailurePath(t *testing.T) {
	for _, held := range []string{"bit", "decimal(10,0)", "money", "varchar(4)"} {
		t.Run(held, func(t *testing.T) {
			c := qt.New(t)
			got, ok := sqlservertype.NumberByteLength(held)
			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, 0)
		})
	}
}

// TestBinaryLength_HappyPath holds binary types with a stated length.
func TestBinaryLength_HappyPath(t *testing.T) {
	tests := []struct {
		typ  string
		want int
	}{{"binary(2)", 2}, {"VARBINARY(8)", 8}, {"binary varying(3)", 3}}
	for _, test := range tests {
		t.Run(test.typ, func(t *testing.T) {
			c := qt.New(t)
			got, ok := sqlservertype.BinaryLength(test.typ)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// TestBinaryLength_FailurePath holds a binary type with no length, max and
// other types.
func TestBinaryLength_FailurePath(t *testing.T) {
	for _, typ := range []string{"binary", "varbinary(max)", "varchar(4)", "image"} {
		t.Run(typ, func(t *testing.T) {
			c := qt.New(t)
			got, ok := sqlservertype.BinaryLength(typ)
			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, 0)
		})
	}
}

// TestUnalterableChange_HappyPath holds the changes SQL Server 2025 refuses
// after a plan has started, measured with Msg 4927 and 4928.
func TestUnalterableChange_HappyPath(t *testing.T) {
	tests := []struct {
		current, declared string
		want              sqlservertype.Unalterable
	}{
		{"timestamp", "datetime2", sqlservertype.RowversionRetyped},
		{"TIMESTAMP", "binary(8)", sqlservertype.RowversionRetyped},
		{"int", "rowversion", sqlservertype.RowversionDeclared},
		{"integer", "TIMESTAMP", sqlservertype.RowversionDeclared},
		{"ntext", "text", sqlservertype.LargeObjectRetyped},
		{"text", "ntext", sqlservertype.LargeObjectRetyped},
		{"TEXT", "image", sqlservertype.LargeObjectRetyped},
		{"image", "text", sqlservertype.LargeObjectRetyped},
		{"image", "ntext", sqlservertype.LargeObjectRetyped},
		{"ntext", "image", sqlservertype.LargeObjectRetyped},
		{"NVARCHAR(MAX)", "image", sqlservertype.ImageTypeClash},
		{"nchar(5)", "image", sqlservertype.ImageTypeClash},
		{"sysname", "image", sqlservertype.ImageTypeClash},
		{"int", "image", sqlservertype.ImageTypeClash},
		{"datetime2", "image", sqlservertype.ImageTypeClash},
		{"xml", "image", sqlservertype.ImageTypeClash},
		{"sql_variant", "image", sqlservertype.ImageTypeClash},
	}
	for _, test := range tests {
		t.Run(test.current+" to "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.UnalterableChange(test.current, test.declared), qt.Equals, test.want)
		})
	}
}

// TestUnalterableChange_FailurePath holds changes SQL Server makes in place,
// a portable timestamp with a precision, which is no rowversion, and a type of
// no known family, which is left to the server.
func TestUnalterableChange_FailurePath(t *testing.T) {
	tests := []struct{ current, declared string }{
		{"timestamp(6)", "datetime2(3)"}, {"ntext", "nvarchar(max)"}, {"nvarchar(max)", "text"}, {"text", "varchar(max)"},
		{"int", "bigint"}, {"text", "text"}, {"varchar(max)", "image"}, {"char(10)", "image"}, {"varbinary(10)", "image"},
		{"binary(10)", "image"}, {"dbo.alias", "image"},
	}
	for _, test := range tests {
		t.Run(test.current+" to "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.UnalterableChange(test.current, test.declared), qt.Equals, sqlservertype.Alterable)
		})
	}
}

// TestLargeObjectSteps_HappyPath holds the chains of ALTER COLUMN measured on
// SQL Server 2025 between text, ntext and image.
func TestLargeObjectSteps_HappyPath(t *testing.T) {
	tests := []struct {
		current, declared string
		want              []string
	}{
		{"text", "ntext", []string{"varchar(max)"}},
		{"TEXT", "image", []string{"varchar(max)"}},
		{"NTEXT", "text", []string{"nvarchar(max)"}},
		{"image", "text", []string{"varbinary(max)", "varchar(max)"}},
		{"image", "ntext", []string{"varbinary(max)", "nvarchar(max)"}},
	}
	for _, test := range tests {
		t.Run(test.current+" to "+test.declared, func(t *testing.T) {
			c := qt.New(t)
			got, ok := sqlservertype.LargeObjectSteps(test.current, test.declared)
			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// TestLargeObjectSteps_FailurePath holds ntext under image, which no ALTER
// COLUMN reaches: nvarchar(max) refuses image with Msg 206, so the values
// convert only through CONVERT.
func TestLargeObjectSteps_FailurePath(t *testing.T) {
	c := qt.New(t)

	got, ok := sqlservertype.LargeObjectSteps("ntext", "image")

	c.Assert(ok, qt.IsFalse)
	c.Assert(got, qt.IsNil)
}

// TestNational holds the national character types under their spellings, and
// a code-page type and a binary type, which are not.
func TestNational(t *testing.T) {
	tests := []struct {
		typ  string
		want bool
	}{
		{"nvarchar(max)", true}, {"NCHAR(5)", true}, {"ntext", true}, {"sysname", true}, {"national character varying(4)", true},
		{"varchar(max)", false}, {"text", false}, {"varbinary(8)", false},
	}
	for _, test := range tests {
		t.Run(test.typ, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.National(test.typ), qt.Equals, test.want)
		})
	}
}

// TestDeclaration_StringLiteral keeps the blanks of a text without quotes and drops
// those around a constant.
func TestDeclaration_StringLiteral(t *testing.T) {
	tests := []struct{ typ, value, want string }{
		{"varchar(9)", " a ", "' a '"}, {"nvarchar(9)", " a", "N' a'"}, {"varchar(9)", "it's", "'it''s'"}, {"varchar(9)", " 'a ' ", "'a '"},
	}
	for _, test := range tests {
		t.Run(test.typ+" "+test.value, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.Declaration{Type: test.typ, Verbatim: true}.StringLiteral(test.value), qt.Equals, test.want)
		})
	}
}

// TestHoldsRowversion holds the types measured on SQL Server 2025 to keep the
// 8 bytes of a rowversion, and those that cut, pad, refuse or rewrite them.
func TestHoldsRowversion(t *testing.T) {
	tests := []struct {
		typ  string
		want bool
	}{
		{"bigint", true}, {"binary(8)", true}, {"varbinary(8)", true}, {"VARBINARY(MAX)", true}, {"varbinary(16)", true}, {"image", true},
		{"int", false}, {"binary(4)", false}, {"binary(10)", false}, {"varbinary(4)", false}, {"datetime2(6)", false},
		{"varchar(20)", false}, {"binary", false},
	}
	for _, test := range tests {
		t.Run(test.typ, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.HoldsRowversion(test.typ), qt.Equals, test.want)
		})
	}
}

// TestNationalOf holds the national type of each code-page character type,
// and a type that has none, answered as it is.
func TestNationalOf(t *testing.T) {
	tests := []struct{ typ, want string }{
		{"char(5)", "nchar(5)"}, {"varchar(3)", "nvarchar(3)"}, {"character varying(4)", "nvarchar(4)"}, {"binary(2)", "binary(2)"},
	}
	for _, test := range tests {
		t.Run(test.typ, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(sqlservertype.NationalOf(test.typ), qt.Equals, test.want)
		})
	}
}
