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
	"strings"

	"ptah.run/internal/defaultlit"
)

var portableTimestamp = regexp.MustCompile(`(?i)^\s*(timestamp|timestamptz)\s*(?:\(\s*([0-9]+)\s*\))?\s*(with(?:out)?\s+time\s+zone)?\s*$`)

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
	case "VARCHAR", "CHARACTER VARYING":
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
// TEXT, `varchar(50)` is VARCHAR(50), `character(5)` is CHAR(5) and `timestamp` is
// TIMESTAMP. A column built by hand under one of these words holds what the word means
// to the server, and declaring the same word changes nothing about it. The server
// refuses every other name [Map] rewrites, or builds what [Map] writes.
func ServerBuilt(declaredType string) (string, bool) {
	switch Base(declaredType) {
	case "TEXT", "TIMESTAMP":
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
// rowversion is TIMESTAMP, sysname is NVARCHAR(128) and dec is DECIMAL.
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
	default:
		return typeName
	}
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
// type, and 'x' beside any other. A value already in quotes keeps them.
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
	value = strings.TrimSpace(value)
	quoted := value
	if !strings.HasPrefix(value, "'") || !strings.HasSuffix(value, "'") {
		quoted = "'" + strings.ReplaceAll(value, "'", "''") + "'"
	}
	if d.Unicode() {
		return "N" + quoted
	}
	return quoted
}
