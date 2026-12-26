// Package sqlservertype maps a declared column type to the SQL Server spelling.
//
// It is a package rather than a function inside the renderer because two callers need
// the same answer: the renderer, which writes the type into DDL, and the schema
// comparison, which has to read a declared `timestamp` and a catalog DATETIME2 as one
// type before deciding whether a column changed. The comparison cannot import the
// renderer, which lives under engine/builtin/internal. A second copy of the table agrees
// when it is written and stops agreeing when the first is extended
// (internal/oracletype is the same shape).
package sqlservertype

import (
	"cmp"
	"regexp"
	"strconv"
	"strings"

	"ptah.run/internal/defaultlit"
)

var portableTimestamp = regexp.MustCompile(`(?i)^\s*(timestamp|timestamptz)\s*(?:\(\s*([0-9]+)\s*\))?\s*(with(?:out)?\s+time\s+zone)?\s*$`)

var collationName = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// ValidCollationName reports whether name can occupy the unquoted name
// position of a SQL Server COLLATE clause. The server checks availability.
func ValidCollationName(name string) bool { return collationName.MatchString(name) }

// CodePageString reports whether a character column stores its values in
// the code page of its collation.
func CodePageString(typ string) bool {
	switch Base(typ) {
	case "CHAR", "CHARACTER", "VARCHAR", "CHAR VARYING", "CHARACTER VARYING", "TEXT":
		return true
	default:
		return false
	}
}

// Map translates a portable type name to the type the renderer writes on SQL Server.
// A name it does not know stands as written.
//
// VARCHAR is the spelling a schema written for several engines uses, and PostgreSQL's
// and MySQL's varchar hold Unicode, so NVARCHAR is what preserves the meaning. TIMESTAMP
// is DATETIME2 because the server's own `timestamp` is a rowversion, a counter it fills
// in itself.
func Map(declaredType string) string {
	if mapped, ok := mapPortableTimestamp(declaredType); ok {
		return mapped
	}
	switch Base(declaredType) {
	case "INTEGER", "INT4", "SERIAL":
		return "INT"
	case "BIGSERIAL":
		return "BIGINT"
	case "BOOLEAN", "BOOL":
		return "BIT"
	case "TEXT", "CITEXT":
		return "NVARCHAR(MAX)"
	case "VARCHAR", "CHARACTER VARYING", "CHAR VARYING":
		return replaceTypeName(declaredType, "NVARCHAR")
	case "CHAR", "CHARACTER":
		return replaceTypeName(declaredType, "NCHAR")
	case "BYTEA", "BLOB":
		return "VARBINARY(MAX)"
	case "DOUBLE PRECISION":
		return "FLOAT"
	default:
		return declaredType
	}
}

// Foreign reports a portable name SQL Server has no type of, with the type
// [Map] writes for it, and false for any other name. Measured on SQL Server
// 2025 by creating a column of each name: int4, serial, bigserial,
// smallserial, boolean, bool, citext, bytea, blob and timestamptz answer Msg
// 2715 (Cannot find data type), timestamp(3) Msg 2716, and timestamp with or
// without time zone Msg 102. integer, double precision, text, varchar,
// character varying, char, character and a bare timestamp are types of the
// server's own, so they are not foreign.
//
// It answers for the names [Map] rewrites, and SMALLSERIAL, which the
// preparation writes as SMALLINT with IDENTITY. A name neither knows is left
// to the server, since it may name a type the database declares.
func Foreign(declaredType string) (string, bool) {
	if parts := portableTimestamp.FindStringSubmatch(declaredType); parts != nil {
		if strings.EqualFold(parts[1], "timestamp") && parts[2] == "" && parts[3] == "" {
			return "", false
		}
		mapped, _ := mapPortableTimestamp(declaredType)
		return cmp.Or(mapped, "DATETIMEOFFSET"), true
	}
	switch Base(declaredType) {
	case "SERIAL", "BIGSERIAL":
		return Map(declaredType) + " IDENTITY(1,1)", true
	case "SMALLSERIAL":
		return "SMALLINT IDENTITY(1,1)", true
	case "INT4", "BOOLEAN", "BOOL", "CITEXT", "BYTEA", "BLOB":
		return Map(declaredType), true
	default:
		return "", false
	}
}

func mapPortableTimestamp(declaredType string) (string, bool) {
	parts := portableTimestamp.FindStringSubmatch(declaredType)
	if parts == nil || (strings.EqualFold(parts[1], "timestamptz") && parts[3] != "") {
		return "", false
	}
	typeName := "DATETIME2"
	zone := strings.Join(strings.Fields(parts[3]), " ")
	if strings.EqualFold(parts[1], "timestamptz") || strings.EqualFold(zone, "with time zone") {
		typeName = "DATETIMEOFFSET"
	}
	if parts[2] != "" {
		return typeName + "(" + parts[2] + ")", true
	}
	return typeName, true
}

// BareLength reports a character or binary type declared with no length,
// with the length SQL Server gives the column: varchar, nvarchar, varbinary,
// char, nchar and binary, under any of their spellings. Measured on SQL Server
// 2025, a column declared varchar holds varchar(1), and so does each of the
// others. A CAST takes the same bare name as 30, so a statement that relies on
// the bare name means one thing in a column and another in an expression.
func BareLength(declaredType string) (int, bool) {
	if strings.Contains(declaredType, "(") {
		return 0, false
	}
	switch strings.Join(strings.Fields(Base(declaredType)), " ") {
	case "VARCHAR", "CHAR VARYING", "CHARACTER VARYING", "NVARCHAR", "NCHAR VARYING", "NATIONAL CHAR VARYING",
		"NATIONAL CHARACTER VARYING", "VARBINARY", "BINARY VARYING", "CHAR", "CHARACTER", "NCHAR",
		"NATIONAL CHAR", "NATIONAL CHARACTER", "BINARY":
		return 1, true
	default:
		return 0, false
	}
}

// typeFamily groups SQL Server types by what an ALTER COLUMN to a short
// character or binary type does to their values.
type typeFamily int

const (
	familyOther typeFamily = iota
	familyBit
	familyCharacter
	familyNational
	familyBinary
	familySmallInteger
	familyBigInteger
	familyLooseNumber
	familyTime
)

// familyOf is the family of a type name, under any of its spellings.
func familyOf(typeName string) typeFamily {
	switch strings.Join(strings.Fields(Base(typeName)), " ") {
	case "BIT":
		return familyBit
	case "VARCHAR", "CHAR VARYING", "CHARACTER VARYING", "CHAR", "CHARACTER", "TEXT":
		return familyCharacter
	case "NVARCHAR", "NCHAR VARYING", "NATIONAL CHAR VARYING", "NATIONAL CHARACTER VARYING", "NCHAR",
		"NATIONAL CHAR", "NATIONAL CHARACTER", "NTEXT", "SYSNAME":
		return familyNational
	case "VARBINARY", "BINARY VARYING", "BINARY", "IMAGE", "ROWVERSION", "TIMESTAMP":
		return familyBinary
	case "INT", "INTEGER", "SMALLINT", "TINYINT":
		return familySmallInteger
	case "BIGINT":
		return familyBigInteger
	case "DECIMAL", "DEC", "NUMERIC", "FLOAT", "REAL", "DOUBLE PRECISION", "MONEY", "SMALLMONEY", "UNIQUEIDENTIFIER":
		return familyLooseNumber
	case "DATE", "TIME", "DATETIME", "DATETIME2", "SMALLDATETIME", "DATETIMEOFFSET":
		return familyTime
	default:
		return familyOther
	}
}

// CutsToOne reports whether an ALTER COLUMN from held to the character or
// binary type declared, at a length of 1, stores a value that does not fit
// without an error. Measured on SQL Server 2025, a char or varchar column
// takes an int, smallint or tinyint over 9 as *, and a date or time as its
// first character; an nchar or nvarchar column takes a date or time, and a
// binary value, cut; a binary or varbinary column takes the last byte of a
// number, a decimal, a float, money or a uniqueidentifier. The server refuses
// every other conversion that does not fit, loudly: a bigint with Msg 8115, a
// decimal 8115, a float 232, money 234, a uniqueidentifier 8170, a character
// or binary value 2628, xml 6354, and a date under a binary type 257. bit fits.
func CutsToOne(held, declared string) bool {
	source := familyOf(held)
	switch familyOf(declared) {
	case familyCharacter:
		return source == familySmallInteger || source == familyTime
	case familyNational:
		return source == familyTime || source == familyBinary
	case familyBinary:
		return source == familySmallInteger || source == familyBigInteger || source == familyLooseNumber
	default:
		return false
	}
}

// TimeTextLength answers the length of the longest text an ALTER COLUMN to a
// character type writes for a value of a date or time type, and false for any
// other type. Measured on SQL Server 2025 in each of the 34 languages
// sys.syslanguages lists: date is 2020-01-01, ten characters; time(p) is
// 12:34:56 and p digits after a point; datetime2(p) is the date, a space and
// the time; datetimeoffset(p) adds +01:00 after a space. Each of those is
// written the same way in every language, at one length. A precision not
// written is 7. datetime and smalldatetime are written with the month name of
// the session's language: Jan  1 2020 12:34PM, nineteen characters, in
// English, janv  1 2020 12:34PM in French, and up to 25 characters in
// Bulgarian, so a column shorter than 25 cuts some value in some language.
func TimeTextLength(typeName string) (int, bool) {
	if familyOf(typeName) != familyTime {
		return 0, false
	}
	precision := 7
	if _, args, found := strings.Cut(typeName, "("); found {
		digits, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(args), ")")))
		if err != nil {
			return 0, false
		}
		precision = digits
	}
	fraction := 0
	if precision > 0 {
		fraction = precision + 1
	}
	switch Base(typeName) {
	case "DATE":
		return 10, true
	case "TIME":
		return 8 + fraction, true
	case "DATETIME2":
		return 19 + fraction, true
	case "DATETIMEOFFSET":
		return 26 + fraction, true
	default:
		return longestDateTimeText, true
	}
}

// longestDateTimeText is the length of the longest text SQL Server writes for
// a datetime or smalldatetime value in any of its languages; see
// [TimeTextLength].
const longestDateTimeText = 25

// TextInSessionLanguage reports a datetime or smalldatetime held under a char
// or varchar type declared. SQL Server writes such a value with the month name
// of the session's language, and char and varchar count bytes in the code page
// of the database's default collation, so whether a value keeps its text
// depends on the session and the database rather than on the types. Measured
// on SQL Server 2025 with a Bulgarian login, 2020-09-01 12:34 is written with
// the nine Cyrillic letters of September in 25 characters, which a UTF-8
// collation stores in 34 bytes, so varchar(25) keeps the first 16 characters,
// and SQL_Latin1_General_CP1_CI_AS stores "?????????  1 2020 12:34PM" at any
// length. A plan reads the rows in the session that runs it instead
// (internal/typechange), and nchar(25) or nvarchar(25) holds the text of any
// value in any language ([TimeTextLength]).
func TextInSessionLanguage(held, declared string) bool {
	switch Base(held) {
	case "DATETIME", "SMALLDATETIME":
		return familyOf(declared) == familyCharacter && Base(declared) != "TEXT"
	default:
		return false
	}
}

// NumberTextLength answers the length of the longest text an ALTER COLUMN to
// the char or varchar type declared writes for a value of held, an int,
// smallint or tinyint, and false for any other pair. Measured on SQL Server
// 2025, a char or varchar column too short for a number's text takes it as *,
// with no error: -2147483648 is eleven characters, -32768 six and 255 three.
// An nchar or nvarchar column refuses the change with an arithmetic overflow,
// and so does a char or varchar column over a bigint, a decimal, a float or
// money.
func NumberTextLength(held, declared string) (int, bool) {
	if familyOf(declared) != familyCharacter {
		return 0, false
	}
	switch strings.Join(strings.Fields(Base(held)), " ") {
	case "INT", "INTEGER":
		return 11, true
	case "SMALLINT":
		return 6, true
	case "TINYINT":
		return 3, true
	default:
		return 0, false
	}
}

// NumberByteLength answers the bytes SQL Server stores an int, smallint,
// tinyint or bigint in, and false for any other type. Measured on SQL Server
// 2025, an ALTER COLUMN of such a column to a binary or varbinary type shorter
// than this keeps the low bytes of each value with no error: 70000 under
// binary(2) is 0x1170, 300 under binary(1) 0x2C, and 5000000000 under
// binary(4) 0x2A05F200. A type of this length or longer keeps every value.
func NumberByteLength(held string) (int, bool) {
	switch strings.Join(strings.Fields(Base(held)), " ") {
	case "TINYINT":
		return 1, true
	case "SMALLINT":
		return 2, true
	case "INT", "INTEGER":
		return 4, true
	case "BIGINT":
		return 8, true
	default:
		return 0, false
	}
}

// BinaryLength answers the length a binary or varbinary type is declared
// with, and false for max, for a type with no length and for any other type.
func BinaryLength(typeName string) (int, bool) {
	switch strings.Join(strings.Fields(Base(typeName)), " ") {
	case "BINARY", "VARBINARY", "BINARY VARYING":
	default:
		return 0, false
	}
	_, arguments, found := strings.Cut(typeName, "(")
	if !found {
		return 0, false
	}
	length, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(arguments), ")")))
	return length, err == nil
}

// Unalterable is how SQL Server answers an ALTER COLUMN it refuses after a
// plan has started ([UnalterableChange]).
type Unalterable int

const (
	// Alterable is a change SQL Server makes in place.
	Alterable Unalterable = iota
	// RowversionRetyped is a rowversion column given another type, which SQL
	// Server refuses with Msg 4928.
	RowversionRetyped
	// RowversionDeclared is a column of another type given a rowversion,
	// which SQL Server refuses with Msg 4927.
	RowversionDeclared
	// LargeObjectRetyped is a text, ntext or image column given another of
	// the three, which SQL Server refuses with Msg 4927.
	LargeObjectRetyped
	// ImageTypeClash is a column of a type image does not convert from given
	// image, which SQL Server refuses with Msg 206 (operand type clash):
	// nvarchar(max) and the other types [UnalterableChange] names.
	ImageTypeClash
)

// UnalterableChange answers how SQL Server refuses an ALTER COLUMN of a column
// holding current to declared, and [Alterable] for a change it makes. Measured
// on SQL Server 2025: a rowversion column changed to datetime2 or binary(8)
// fails with Msg 4928, an int changed to rowversion with Msg 4927, every
// change between text, ntext and image with Msg 4927, and a change to image
// with Msg 206 from nvarchar, nchar, nvarchar(max), sysname, bit, int, bigint,
// decimal, uniqueidentifier, date, datetime2, xml and sql_variant, where
// varchar, char, varbinary and binary of any length change in place. current
// is the type the column holds, as the comparison records it
// ([ptah.run/core/difftypes.ColumnDiff.PreviousType]). The planner refuses
// such a change by name, and the comparison reads no values for it
// (migration/schemadiff), so the two agree.
func UnalterableChange(current, declared string) Unalterable {
	switch {
	case Rowversion(current) && !Rowversion(declared):
		return RowversionRetyped
	case Rowversion(declared) && !Rowversion(current):
		return RowversionDeclared
	case largeObject(current) && largeObject(declared) && Base(current) != Base(declared):
		return LargeObjectRetyped
	case Base(declared) == "IMAGE" && clashesWithImage(current):
		return ImageTypeClash
	default:
		return Alterable
	}
}

// clashesWithImage reports whether SQL Server refuses to change a column of
// typeName to image with Msg 206. A type of no family this package knows, such
// as an alias type, is left to the server.
func clashesWithImage(typeName string) bool {
	switch familyOf(typeName) {
	case familyNational, familyBit, familySmallInteger, familyBigInteger, familyLooseNumber, familyTime:
		return true
	default:
		switch Base(typeName) {
		case "XML", "SQL_VARIANT":
			return true
		default:
			return false
		}
	}
}

// LargeObjectSteps answers the types an ALTER COLUMN from the large object
// type current reaches declared through, one change each, and false where no
// chain of ALTER COLUMN reaches it. Measured on SQL Server 2025: text takes
// ntext through varchar(max), and image through varchar(max), keeping each
// byte of a NULL, an empty and a code-page value; ntext takes text through
// nvarchar(max); image takes text through varbinary(max) and varchar(max), and
// ntext through varbinary(max) and nvarchar(max). An nvarchar(max) column
// does not take image (Msg 206), so ntext reaches image only through CONVERT.
func LargeObjectSteps(current, declared string) ([]string, bool) {
	steps, found := largeObjectSteps[[2]string{Base(current), Base(declared)}]
	return steps, found
}

var largeObjectSteps = map[[2]string][]string{
	{"TEXT", "NTEXT"}:  {"varchar(max)"},
	{"TEXT", "IMAGE"}:  {"varchar(max)"},
	{"NTEXT", "TEXT"}:  {"nvarchar(max)"},
	{"IMAGE", "TEXT"}:  {"varbinary(max)", "varchar(max)"},
	{"IMAGE", "NTEXT"}: {"varbinary(max)", "nvarchar(max)"},
}

func largeObject(typeName string) bool {
	switch Base(typeName) {
	case "TEXT", "NTEXT", "IMAGE":
		return true
	default:
		return false
	}
}

// NationalOf is the national character type of the same kind as the char or
// varchar type typeName, with its length: nchar(5) for char(5) and
// nvarchar(5) for varchar(5). Any other type is answered as it is.
func NationalOf(typeName string) string {
	trimmed := strings.TrimSpace(typeName)
	switch strings.Join(strings.Fields(Base(trimmed)), " ") {
	case "CHAR", "CHARACTER":
		return replaceTypeName(trimmed, "nchar")
	case "VARCHAR", "CHAR VARYING", "CHARACTER VARYING":
		return replaceTypeName(trimmed, "nvarchar")
	default:
		return trimmed
	}
}

// Rowversion reports whether typeName names a rowversion, under either of its
// names: the catalog calls it TIMESTAMP. SQL Server refuses an ALTER COLUMN to
// a rowversion with Msg 4927 and one of a rowversion column with Msg 4928.
//
// A rowversion takes no width: SQL Server refuses timestamp(6) with Msg 2716,
// so a name with a parameter list is the portable timestamp, a datetime2.
func Rowversion(typeName string) bool {
	return strings.EqualFold(strings.TrimSpace(Stored(typeName)), "TIMESTAMP")
}

// National reports whether typeName is a national character type, under any
// of its spellings: nchar, nvarchar, ntext and sysname.
func National(typeName string) bool {
	return familyOf(typeName) == familyNational
}

// HoldsRowversion reports whether a column of typeName keeps every byte of a
// rowversion copied into it. Measured on SQL Server 2025, bigint, binary(8),
// varbinary(8), varbinary(max) and image keep all 8; int and binary(4) keep
// the low or the high 4 with no error, a longer binary pads the value,
// datetime2 refuses the copy with Msg 206, and varchar stores the bytes as
// characters.
func HoldsRowversion(typeName string) bool {
	switch strings.Join(strings.Fields(Base(typeName)), " ") {
	case "BIGINT", "IMAGE":
		return true
	case "BINARY":
		length, sized := BinaryLength(typeName)
		return sized && length == 8
	case "VARBINARY", "BINARY VARYING":
		length, sized := BinaryLength(typeName)
		return !sized && strings.Contains(strings.ToUpper(typeName), "MAX") || sized && length >= 8
	default:
		return false
	}
}

// CharacterLength answers the length a character type, national or not, is
// declared with, and false for max, for a type with no length and for any
// other type.
func CharacterLength(typeName string) (int, bool) {
	family := familyOf(typeName)
	open := strings.Index(typeName, "(")
	if (family != familyCharacter && family != familyNational) || open < 0 {
		return 0, false
	}
	length, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(typeName[open+1:]), ")")))
	return length, err == nil
}

// Declaration is a column's declared type, as the renderer reads it.
type Declaration struct {
	// Type is the type as declared.
	Type string
	// Verbatim reports a type named for this target, by sql() or by a catalog. It is written
	// as it stands: applied to one of those, [Map] builds another column, since varchar is
	// one byte per character and nvarchar is two (stokaro/ptah#2147).
	Verbatim bool
}

// Rendered is the type the renderer writes for the declaration.
func (d Declaration) Rendered() string {
	if trimmed := strings.TrimSpace(d.Type); d.Verbatim && trimmed != "" {
		return trimmed
	}
	return Map(d.Type)
}

// ServerBuilt is the type the server builds from a portable name that is also the name
// of one of its own types, spelled as declared, and false for any other name. Measured
// on SQL Server 2025 by creating a column of each name and reading it back: `text` is
// TEXT, `varchar(50)` is VARCHAR(50) and `character(5)` is CHAR(5). A column built by
// hand under one of these words holds the kind of value the portable word asks for, and
// declaring the same word changes nothing about it. The server builds a rowversion
// from `timestamp`, which holds no time, so the portable word, a DATETIME2, does not
// match it (stokaro/ptah#7504). The server refuses every other name [Map] rewrites, or
// builds what [Map] writes.
func ServerBuilt(declaredType string) (string, bool) {
	switch Base(declaredType) {
	case "TEXT":
		if strings.Contains(declaredType, "(") {
			return "", false
		}
		return declaredType, true
	case "VARCHAR", "CHARACTER VARYING":
		return replaceTypeName(declaredType, "VARCHAR"), true
	case "CHAR", "CHARACTER":
		return replaceTypeName(declaredType, "CHAR"), true
	default:
		return "", false
	}
}

// BareNumber reports whether value, a column default's literal, is written as
// a number for a column of declaredType: a plain number beside a type Map
// turns into a number type. SQL Server stores DEFAULT -1 as ((-1)) and
// DEFAULT '-1' as ('-1'), a string converted on every insert. Beside any other
// type the literal keeps its quotes, since on an NVARCHAR column '007' and 007
// are different defaults.
//
// The renderer asks it of a column it creates and the planner of a default it
// sets on a column that exists, whose ALTER TABLE ... ADD DEFAULT carries no
// type; one predicate keeps the two statements writing one default one way.
func BareNumber(declaredType, value string) bool {
	switch Base(Map(declaredType)) {
	case "TINYINT", "SMALLINT", "INT", "BIGINT", "DECIMAL", "NUMERIC", "FLOAT", "REAL", "MONEY", "SMALLMONEY":
		return defaultlit.IsPlainNumber(strings.TrimSpace(value))
	default:
		return false
	}
}

// Stored is the spelling the catalog reports for a type of the server's own
// that has a second name, and typeName as it stands for any other type: a
// rowversion is TIMESTAMP, sysname is NVARCHAR(128) and dec is DECIMAL, and
// each SQL-standard synonym of a character or binary type is the type, such
// as national character varying(20), which is NVARCHAR(20).
// Measured on SQL Server 2025, sys.columns names a rowversion column
// timestamp, a dec(5,1) column decimal(5,1), and a sysname column nvarchar of
// 256 bytes under the user type sysname. Compared as written, each of the
// three planned an ALTER COLUMN on every run, and the one to rowversion fails
// with Msg 4927.
//
// It reads a type as the server reads it, so it is asked of a type that is
// written as it stands ([Declaration.Rendered]), never of a portable name:
// there timestamp is DATETIME2.
func Stored(typeName string) string {
	switch Base(typeName) {
	case "ROWVERSION":
		return "TIMESTAMP"
	case "SYSNAME":
		return "NVARCHAR(128)"
	case "DEC":
		return replaceTypeName(strings.TrimSpace(typeName), "DECIMAL")
	}
	if synonym, ok := characterSynonyms[strings.Join(strings.Fields(Base(typeName)), " ")]; ok {
		return replaceTypeName(strings.TrimSpace(typeName), synonym)
	}
	return typeName
}

// characterSynonyms are the SQL-standard spellings SQL Server takes for its
// character and binary types, with the type each builds. Measured on SQL
// Server 2025, a column of each spelling reads back under the type's own name
// in sys.columns.
var characterSynonyms = map[string]string{
	"CHARACTER VARYING":          "VARCHAR",
	"CHAR VARYING":               "VARCHAR",
	"CHARACTER":                  "CHAR",
	"NATIONAL CHARACTER VARYING": "NVARCHAR",
	"NATIONAL CHAR VARYING":      "NVARCHAR",
	"NCHAR VARYING":              "NVARCHAR",
	"NATIONAL CHARACTER":         "NCHAR",
	"NATIONAL CHAR":              "NCHAR",
	"NATIONAL TEXT":              "NTEXT",
	"BINARY VARYING":             "VARBINARY",
}

// NotNullByDefault reports that the declaration renders a type whose column is
// NOT NULL unless it says NULL: a rowversion, under either name, and sysname.
// Measured on SQL Server 2025, CREATE TABLE p (a rowversion, b sysname)
// builds both NOT NULL, and a rowversion NULL or sysname NULL builds a
// nullable column. Any other type takes the session's nullability, which
// makes a column nullable when it says neither.
func (d Declaration) NotNullByDefault() bool {
	switch Base(d.Rendered()) {
	case "TIMESTAMP", "ROWVERSION", "SYSNAME":
		return true
	default:
		return false
	}
}

// Base returns a type without its argument list, upper-cased.
func Base(typeName string) string {
	base := strings.ToUpper(strings.TrimSpace(typeName))
	if open := strings.Index(base, "("); open >= 0 {
		base = strings.TrimSpace(base[:open])
	}
	return base
}

func replaceTypeName(original, replacement string) string {
	if open := strings.Index(original, "("); open >= 0 {
		return replacement + original[open:]
	}
	return replacement
}

// Unicode reports whether the declaration renders one of SQL Server's Unicode
// character types: NCHAR, NVARCHAR, NTEXT or SYSNAME.
func (d Declaration) Unicode() bool {
	switch Base(d.Rendered()) {
	case "NCHAR", "NVARCHAR", "NTEXT", "SYSNAME":
		return true
	default:
		return false
	}
}

// StringLiteral writes value, a column default's literal, as the string
// constant a column of the declaration takes: N'x' beside a Unicode character
// type, and 'x' beside any other. A value already in quotes keeps them. Blanks at
// the ends of any other value are part of the text.
//
// Without the N the server reads the constant in the code page of the
// database's collation when it creates the default, and keeps a character
// outside it as a question mark. Measured on SQL Server 2025 under
// SQL_Latin1_General_CP1_CI_AS, DEFAULT '日本' on an NVARCHAR(5) column is
// stored as ('??') and DEFAULT N'日本' as (N'日本'). Beside VARCHAR the N is
// left out: the column holds the code page's characters either way, and the
// catalog keeps the default as written.
//
// The renderer asks it of a column it creates and the planner of a default it
// sets on a column that exists, whose ALTER TABLE ... ADD DEFAULT carries no
// type, as for [BareNumber].
func (d Declaration) StringLiteral(value string) string {
	quoted := strings.TrimSpace(value)
	if !strings.HasPrefix(quoted, "'") || !strings.HasSuffix(quoted, "'") {
		quoted = "'" + strings.ReplaceAll(value, "'", "''") + "'"
	}
	if d.Unicode() {
		return "N" + quoted
	}
	return quoted
}
