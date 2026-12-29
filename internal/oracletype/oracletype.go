// Package oracletype maps a declared column type to the Oracle spelling.
//
// It is a package rather than a function inside the renderer because two
// callers need the SAME answer: the renderer, which writes the type into DDL,
// and the schema comparison, which has to fold a declared TEXT and a catalog
// CLOB into one type before deciding whether a column changed. When they
// disagreed, comparing a declaration against a database Ptah had just built
// from it reported an ALTER for every column -- `clob -> text`,
// `number(10) -> integer`, `number(1) -> boolean` -- on a schema that matched.
//
// The comparison cannot import the renderer's own copy, which lives under
// engine/builtin/internal. Copying the table into the comparison is what SQLite
// does today in migration/schemadiff, and a copy is exactly what drifts
// (stokaro/ptah#1875).
package oracletype

import (
	"strconv"
	"strings"

	"ptah.run/internal/pgtypename"
)

// Map translates a declared type to the Oracle spelling.
//
// Every mapping below was measured on 23.26 and on 21.3, by creating a column
// of the Oracle type and reading user_tab_columns back. Three of them are worth
// keeping the measurement next to:
//
//   - BOOLEAN is a real type on 23.26 and ORA-00902, invalid datatype, on 21.3.
//     It is rendered as NUMBER(1) on both lines rather than gated on a
//     capability key, because that is the spelling every supported line accepts
//     and the one an Oracle schema conventionally carries. Reading it back as a
//     boolean is the reader's job, the same normalization every dialect here
//     needs -- INTEGER also comes back as NUMBER.
//   - TEXT has no Oracle counterpart of the same shape: VARCHAR2 is capped at
//     32767 bytes even with extended sizes, so an uncapped text column becomes
//     CLOB.
//   - INTEGER, SMALLINT, DECIMAL and NUMERIC are all NUMBER in the catalog --
//     INTEGER reads back as NUMBER with a NULL precision and a scale of 0 --
//     so they are rendered as the NUMBER precisions that survive a round trip
//     rather than as the aliases Oracle accepts and then discards.
func Map(declaredType string) string {
	declared := strings.TrimSpace(declaredType)
	base, arguments := splitTypeArguments(strings.ToUpper(declared))
	if base == "BINARY" || base == "VARBINARY" {
		// A short binary key needs RAW. Oracle cannot index a BLOB.
		// STANDARD databases limit a RAW column to 2000 bytes.
		if size, err := strconv.Atoi(strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(arguments, "("), ")"))); err == nil && size > 0 && size <= 2000 {
			return "RAW(" + strconv.Itoa(size) + ")"
		}
	}
	if base == "TIMESTAMP" && strings.HasSuffix(arguments, " WITHOUT TIME ZONE") {
		return "TIMESTAMP" + strings.TrimSuffix(arguments, " WITHOUT TIME ZONE")
	}

	if qualified, ok := zonedPrecision(base, arguments); ok {
		return qualified
	}
	if integer := pgtypename.SerialInteger(base); integer != "" {
		return fixedTypes[strings.ToUpper(integer)]
	}
	if mapped, ok := fixedTypes[base]; ok {
		return mapped
	}
	return parameterizedType(base, arguments, declared)
}

// fixedTypes are the declared types whose Oracle spelling carries no
// argument from the declaration.
//
// The integer family is here rather than passed through because Oracle's
// INTEGER and SMALLINT are aliases it discards: measured, a column declared
// INTEGER reads back from user_tab_columns as NUMBER with a NULL precision and
// a scale of 0, which is a different type from the NUMBER(10) a reader would
// have to compare against. Writing the NUMBER precision that survives the round
// trip is what keeps a declared column and a catalog column the same column.
var fixedTypes = map[string]string{
	"BOOLEAN":          "NUMBER(1)",
	"BOOL":             "NUMBER(1)",
	"TINYINT":          "NUMBER(3)",
	"SMALLINT":         "NUMBER(5)",
	"INT2":             "NUMBER(5)",
	"INTEGER":          "NUMBER(10)",
	"INT":              "NUMBER(10)",
	"INT4":             "NUMBER(10)",
	"MEDIUMINT":        "NUMBER(10)",
	"BIGINT":           "NUMBER(19)",
	"INT8":             "NUMBER(19)",
	"AUTO_INCREMENT":   "NUMBER(10)",
	"IDENTITY":         "NUMBER(19)",
	"REAL":             "BINARY_FLOAT",
	"FLOAT4":           "BINARY_FLOAT",
	"DOUBLE PRECISION": "BINARY_DOUBLE",
	"FLOAT8":           "BINARY_DOUBLE",
	"DOUBLE":           "BINARY_DOUBLE",
	// VARCHAR2 is capped at 32767 bytes even with extended sizes, so an
	// uncapped text column has to be a LOB.
	"TEXT":       "CLOB",
	"CITEXT":     "CLOB",
	"LONGTEXT":   "CLOB",
	"MEDIUMTEXT": "CLOB",
	"TINYTEXT":   "CLOB",
	"BYTEA":      "BLOB",
	"BLOB":       "BLOB",
	"LONGBLOB":   "BLOB",
	"MEDIUMBLOB": "BLOB",
	"TINYBLOB":   "BLOB",
	"VARBINARY":  "BLOB",
	"BINARY":     "BLOB",
	// 16 raw bytes rather than the 36-character text form: RAW(16) is what
	// Oracle's own SYS_GUID() produces, so a column declared UUID here and one
	// filled by the database agree.
	"UUID":                        "RAW(16)",
	"TIMESTAMP WITHOUT TIME ZONE": "TIMESTAMP",
	"TIMESTAMPTZ":                 "TIMESTAMP WITH TIME ZONE",
	"TIMESTAMP WITH TIME ZONE":    "TIMESTAMP WITH TIME ZONE",
	"DATETIME":                    "TIMESTAMP",
	// Measured accepted on 23.26 and 21.3 alike, reported back as
	// data_type=JSON.
	"JSON":  "JSON",
	"JSONB": "JSON",
	"XML":   "XMLTYPE",
}

// zonedPrecision writes a precision a declared name carries where Oracle's spelling of
// that name holds it, behind TIMESTAMP. Taken from fixedTypes, `timestamptz(3)` would
// lose its digits: the column built holds six, and a declaration of three never matches
// it.
func zonedPrecision(base, arguments string) (string, bool) {
	if arguments == "" {
		return "", false
	}
	switch base {
	case "TIMESTAMPTZ":
		return "TIMESTAMP" + arguments + " WITH TIME ZONE", true
	case "DATETIME":
		return "TIMESTAMP" + arguments, true
	default:
		return "", false
	}
}

// serverBuilt holds the declared names the server builds another way than [Map] does,
// as the catalog then spells the column. Measured on 23.26, by creating a column of each
// name and reading it back. A column built by hand under one of these names holds what
// the name means to the server, and declaring the same name changes nothing about it.
var serverBuilt = map[string]string{
	"INTEGER":          "NUMBER(*,0)",
	"INT":              "NUMBER(*,0)",
	"SMALLINT":         "NUMBER(*,0)",
	"DECIMAL":          "NUMBER(*,0)",
	"NUMERIC":          "NUMBER(*,0)",
	"DOUBLE PRECISION": "FLOAT(126)",
	"REAL":             "FLOAT(63)",
	"BOOLEAN":          "BOOLEAN",
	"BOOL":             "BOOLEAN",
}

// ServerBuilt reports whether catalogType is what the server builds when a column is
// declared with this name. A name [Map] writes otherwise has two columns that match it:
// the one Ptah renders, and the one the server builds from the same word.
func ServerBuilt(declaredType, catalogType string) bool {
	built, named := serverBuilt[strings.ToUpper(strings.TrimSpace(declaredType))]
	return named && strings.EqualFold(built, strings.TrimSpace(catalogType))
}

// parameterizedType answers the types that carry the declaration's own
// argument list.
func parameterizedType(base, arguments, declared string) string {
	switch base {
	case "DECIMAL", "NUMERIC", "NUMBER":
		return "NUMBER" + withoutZeroScale(arguments)
	case "VARCHAR", "CHARACTER VARYING":
		if arguments == "" {
			return "VARCHAR2(4000)"
		}
		return "VARCHAR2" + arguments
	case "CHAR", "CHARACTER":
		return "CHAR" + arguments
	case "VECTOR":
		return vectorType(arguments, declared)
	default:
		return declared
	}
}

// vectorType writes a VECTOR declaration the way the catalog reports it back.
//
// The server fills in what a declaration leaves out and reports the completed
// form in ALL_TAB_COLS.VECTOR_INFO: measured on Oracle Free 23.26.3.0.0, a bare
// VECTOR reads back as VECTOR(*,*,DENSE), VECTOR(1536, FLOAT32) as
// VECTOR(1536,FLOAT32,DENSE), and VECTOR(1000, INT8, SPARSE) unchanged but for
// the spaces. A declaration that keeps its own spelling therefore never matches
// its own column, which is the defect withoutZeroScale below describes for
// NUMBER: the comparator proposes the same MODIFY on every run.
//
// An unspecified dimension and an unspecified format are both `*`, which is
// also how a declaration may write them, so the two spellings converge here
// rather than at the comparator.
//
// A list longer than the three the type takes is returned as the author wrote
// it. Oracle answers such a declaration with an error, and completing it here
// would make Ptah accept what the server refuses.
func vectorType(arguments, declared string) string {
	trimmed := strings.TrimSpace(arguments)
	trimmed = strings.TrimPrefix(trimmed, "(")
	trimmed = strings.TrimSuffix(trimmed, ")")
	if strings.TrimSpace(trimmed) == "" {
		return "VECTOR(*,*,DENSE)"
	}

	resolved := []string{"*", "*", "DENSE"}
	stated := strings.Split(trimmed, ",")
	if len(stated) > len(resolved) {
		return declared
	}
	for i, part := range stated {
		value := strings.TrimSpace(part)
		if value == "" {
			continue
		}
		resolved[i] = strings.ToUpper(value)
	}
	return "VECTOR(" + strings.Join(resolved, ",") + ")"
}

// withoutZeroScale drops an explicit scale of zero, which Oracle does not keep.
//
// `NUMBER(10,0)` and `NUMBER(10)` are one type -- the default scale IS zero --
// and `user_tab_columns` reports the second. A declaration writing the first
// therefore never matched its own column: measured on Oracle Free 23, applying
// one document twice planned
// `ALTER TABLE items MODIFY (id number(10,0))` on the second run and on every
// run after it (stokaro/ptah#2057).
//
// Only a literal `,0` is dropped. A scale that is not zero is part of the type
// and the catalog reports it, so `NUMBER(10,2)` passes through untouched.
func withoutZeroScale(arguments string) string {
	trimmed := strings.TrimSpace(arguments)
	if !strings.HasPrefix(trimmed, "(") || !strings.HasSuffix(trimmed, ")") {
		return arguments
	}
	precision, scale, split := strings.Cut(trimmed[1:len(trimmed)-1], ",")
	// `NUMBER(*,0)` is the one spelling the zero belongs to: it holds no fraction, where
	// `NUMBER(*)` is a bare NUMBER and holds one.
	if !split || strings.TrimSpace(scale) != "0" || strings.TrimSpace(precision) == "*" {
		return arguments
	}
	return "(" + strings.TrimSpace(precision) + ")"
}
func splitTypeArguments(upper string) (base, arguments string) {
	index := strings.Index(upper, "(")
	if index < 0 {
		return upper, ""
	}
	return strings.TrimSpace(upper[:index]), strings.TrimSpace(upper[index:])
}

// IsDatetime reports whether a column declared as declaredType is created as an
// Oracle DATE or TIMESTAMP column.
//
// It reads the type [Map] lands on rather than the declared spelling, so a
// writer of row values and the renderer that created the column agree about
// which columns hold a moment. That matters because Oracle refuses a plain
// string for such a column: its default NLS_TIMESTAMP_FORMAT is DD-MON-RR, and
// measured on 23.26 both '2024-03-01 12:30:45' and '2024-03-01 12:30:45+00:00'
// answer ORA-01843, while TIMESTAMP '2024-03-01 12:30:45+00:00' is accepted by
// DATE, TIMESTAMP and TIMESTAMP WITH TIME ZONE columns alike.
func IsDatetime(declaredType string) bool {
	mapped := Base(Map(declaredType))
	return mapped == "DATE" || strings.HasPrefix(mapped, "TIMESTAMP")
}

// IsNumeric reports whether declaredType becomes a number type on Oracle:
// NUMBER, FLOAT, BINARY_FLOAT or BINARY_DOUBLE. A boolean, which becomes
// NUMBER(1), counts as one.
func IsNumeric(declaredType string) bool {
	switch Base(Map(declaredType)) {
	case "NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE":
		return true
	default:
		return false
	}
}

// Base returns the declared type without its argument list, upper-cased.
//
// It is exported because a caller that needs to recognize a declared type --
// the renderer deciding whether a default literal belongs to a BOOLEAN that
// became NUMBER(1), for instance -- must split it the same way [Map] does. A
// second splitter would be a second place for `DOUBLE PRECISION` and
// `TIMESTAMP WITH TIME ZONE` to be handled differently.
func Base(declaredType string) string {
	base, _ := splitTypeArguments(strings.ToUpper(strings.TrimSpace(declaredType)))
	return base
}
