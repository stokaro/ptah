package compare

import (
	"strings"

	"ptah.run/internal/defaultlit"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// literalsAsRead returns a declared literal default and the default a catalog
// reports in forms that are equal when the column stores one value.
//
// The declared literal is quoted the way a catalog reports it
// ([defaultlit.AsRead]). Where a backslash in a string escapes the character
// after it, as on the MySQL family and ClickHouse, a text default is compared
// by the string it stores rather than by its spelling: the engines spell one
// value several ways. Measured on ClickHouse 26.10, a default declared with a
// doubled quote reports the quote behind a backslash, `'it\'s;x'`, where the
// MySQL family doubles the quote. Compared by spelling, a declaration plans
// the column on every apply.
func literalsAsRead(declared, reported, typeName, dialect string) (comparedDeclared, comparedReported string) {
	lexing := dialectlexer.Options(dialect)
	if !lexing.BackslashEscapes || !defaultlit.StoresText(typeName) {
		return defaultlit.AsRead(typeName, declared), reported
	}
	return storedText(defaultlit.AsReadEscaped(typeName, declared), lexing), storedText(reported, lexing)
}

// storedText writes a single-quoted string literal as the string it stores,
// in one spelling: in quotes, with each backslash and each quote doubled.
// Two literals that store one string under lexing come out equal. Anything
// that is not one such literal is returned as it is.
func storedText(value string, lexing lexer.Options) string {
	trimmed := strings.TrimSpace(value)
	if !strings.HasPrefix(trimmed, "'") {
		return value
	}
	text, ok := lexer.StringValue(trimmed, lexing)
	if !ok {
		return value
	}
	return "'" + strings.ReplaceAll(strings.ReplaceAll(text, `\`, `\\`), "'", "''") + "'"
}

// mysqlStoredDefaultLiteral recognizes the catalog's parenthesized literal
// defaults. The usual session character set introducer is added to strings
// even when the schema did not write one.
func mysqlStoredDefaultLiteral(reported string) string {
	unwrapped := strings.TrimSpace(reported)
	// Verify the entire remaining token below. Trimming a pair here does
	// not need to lex the contents of a MySQL backslash-escaped string.
	for strings.HasPrefix(unwrapped, "(") && strings.HasSuffix(unwrapped, ")") {
		unwrapped = strings.TrimSpace(unwrapped[1 : len(unwrapped)-1])
	}
	for _, prefix := range []string{"_utf8mb4", "_latin1"} {
		if !strings.HasPrefix(strings.ToLower(unwrapped), prefix) {
			continue
		}
		candidate := strings.TrimSpace(unwrapped[len(prefix):])
		if prefix == "_utf8mb4" || strings.IndexFunc(candidate, func(r rune) bool { return r > 127 }) == -1 {
			unwrapped = candidate
		}
		break
	}
	if defaultlit.IsEscapedQuotedString(unwrapped) || defaultlit.IsBinaryString(unwrapped) {
		return unwrapped
	}
	return reported
}

// mysqlTemporalLiteral reports a current-time function the MySQL-family
// renderer also accepts in a literal default on a temporal column.
func mysqlTemporalLiteral(declared, typeName string) bool {
	base, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(typeName)), "(")
	switch base {
	case "date", "time", "year", "datetime", "timestamp":
	default:
		return false
	}
	call, _, hasArguments := strings.Cut(strings.ToUpper(strings.TrimSpace(declared)), "(")
	switch call {
	case "CURRENT_DATE":
		return !hasArguments || strings.HasSuffix(declared, "()")
	case "CURRENT_TIME", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "NOW":
		return true
	default:
		return false
	}
}
