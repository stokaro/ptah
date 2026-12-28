// Package defaultlit decides whether a column default already carries SQL
// literal syntax, so that a renderer quotes it exactly once.
//
// `ast.DefaultValue.Value` has two producers that disagree about the form they
// store, and both are legitimate:
//
//   - struct tags keep the tag verbatim, so `default="active"` arrives bare, as
//     `active`, and has to be quoted before it can be rendered;
//   - the SQL parser keeps the literal as it was written, so
//     `DEFAULT 'active'` arrives as `'active'`, already quoted.
//
// Quoting the second form again is not a cosmetic fault. Measured against
// PostgreSQL 18, a varchar default written in a schema file rendered as
//
//	DEFAULT '''x'''
//
// which applies without an error and stores the three-character value `'x'`
// where `x` was meant. The same treatment of a boolean default is refused
// outright, with `invalid input syntax for type boolean: "'t'"`.
package defaultlit

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// IsSQLLiteral reports whether s is already written as a single-quoted SQL
// string literal, optionally followed by a cast.
//
// It walks the literal instead of testing its two ends. Testing the ends is
// enough for a plain `'active'`, but it misclassifies both a literal that
// carries a cast, `'{}'::jsonb`, which does not end in a quote, and a bare
// value that merely happens to start with one.
func IsSQLLiteral(s string) bool {
	return isLiteral(s, 0, true)
}

// IsEscapedSQLLiteral is [IsSQLLiteral] for an engine that reads a backslash inside a string
// literal as an escape, such as ClickHouse: there `'it\'s'` is one literal, where a reader
// that does not know the escape ends it at the quote behind the backslash.
func IsEscapedSQLLiteral(s string) bool {
	return isLiteral(s, '\\', true)
}

// IsQuotedString reports whether s is exactly one single-quoted string.
func IsQuotedString(s string) bool {
	return isLiteral(s, 0, false)
}

// IsEscapedQuotedString is IsQuotedString with backslash escaping.
func IsEscapedQuotedString(s string) bool {
	return isLiteral(s, '\\', false)
}

// isLiteral walks a literal. escape is the byte that escapes the one behind it, or zero for
// an engine with none.
func isLiteral(s string, escape byte, allowCast bool) bool {
	if len(s) < 2 || s[0] != '\'' {
		return false
	}

	i := 1
	for i < len(s) {
		if escape != 0 && s[i] == escape {
			i += 2
			continue
		}
		if s[i] != '\'' {
			i++
			continue
		}
		// A doubled quote is an escaped quote within the literal, so the
		// literal continues past it.
		if i+1 < len(s) && s[i+1] == '\'' {
			i += 2
			continue
		}
		break
	}
	if i >= len(s) {
		// The opening quote was never closed, so this is not a literal that a
		// renderer can pass through untouched.
		return false
	}

	// Everything after the closing quote has to be a cast. The type name is not
	// checked any further than that: it spans spellings as unlike each other as
	// `jsonb`, `character varying`, `numeric(10,2)` and `text[]`, and the only
	// producer of this shape is the SQL parser, which builds it from a literal
	// it has already recognized.
	rest := s[i+1:]
	return rest == "" || (allowCast && strings.HasPrefix(rest, "::") && len(rest) > 2)
}

// Render returns value ready to follow `DEFAULT`, quoting it with quote only
// when it is not already a literal.
func Render(value string, quote func(string) string) string {
	trimmed := strings.TrimSpace(value)
	if IsSQLLiteral(trimmed) {
		return trimmed
	}
	return quote(value)
}

// RenderEscaped is [Render] for an engine that reads a backslash inside a string literal as an
// escape; see [IsEscapedSQLLiteral].
func RenderEscaped(value string, quote func(string) string) string {
	trimmed := strings.TrimSpace(value)
	if IsEscapedSQLLiteral(trimmed) {
		return trimmed
	}
	return quote(value)
}

// MySQLTemporal reports whether the column can take a current-time default.
// Both the catalog reader and renderer must ignore words in ENUM and SET
// lists. A member such as "update" cannot make another member a function.
func MySQLTemporal(columnType string) bool {
	switch baseTypeName(columnType) {
	case "date", "datetime", "time", "timestamp", "year":
		return true
	}
	return false
}

// MySQLList identifies an ENUM or SET regardless of whitespace before its list.
func MySQLList(columnType string) bool {
	name := baseTypeName(columnType)
	return name == "enum" || name == "set"
}

// StoresText reports whether a column type holds characters, in any dialect's
// spelling: a char, text, clob or string type, or a MySQL ENUM or SET. A
// literal default on such a column is a string, which every renderer writes in
// quotes and every catalog reports in quotes.
func StoresText(columnType string) bool {
	name := strings.ToLower(columnType)
	return strings.Contains(name, "char") || strings.Contains(name, "text") ||
		strings.Contains(name, "clob") || strings.Contains(name, "string") ||
		MySQLList(name)
}

// AsRead returns a literal default the way a catalog reports it for a column of
// columnType. On a column that [StoresText], a value not already written as a
// literal is quoted, each quote inside it doubled, so the bare `x` a struct tag
// declares reads as the `'x'` the catalog holds, and stays a different default
// from an expression spelled `x`. A value already written as a literal is
// returned trimmed, the way [Render] passes it through. On any other column the
// value is returned as written.
func AsRead(columnType, value string) string {
	if !StoresText(columnType) {
		return value
	}
	trimmed := strings.TrimSpace(value)
	if IsSQLLiteral(trimmed) {
		return trimmed
	}
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// AsReadEscaped is [AsRead] for an engine that reads a backslash inside a
// string literal as an escape, such as MySQL under its default sql_mode and
// ClickHouse. A value already written as a literal under that rule
// ([IsEscapedSQLLiteral]) is returned trimmed. Any other value on a column
// that [StoresText] is quoted with each backslash doubled before each quote
// is doubled, so the bare `a\b` a struct tag declares reads as the `'a\\b'`
// MySQL reads back for the three characters it stores.
func AsReadEscaped(columnType, value string) string {
	if !StoresText(columnType) {
		return value
	}
	trimmed := strings.TrimSpace(value)
	if IsEscapedSQLLiteral(trimmed) {
		return trimmed
	}
	return "'" + strings.ReplaceAll(strings.ReplaceAll(value, `\`, `\\`), "'", "''") + "'"
}

// Typed returns value ready to follow `DEFAULT` in the form the column's own
// type takes, which for a number or a boolean is no quotes at all, and quotes
// any other value with quote unless it is already a literal.
//
// PostgreSQL forgives the quoted form -- `DEFAULT '7'` on a bigint is cast on
// the way in and reads back as 7 -- and that forgiveness is why every literal
// was quoted for as long as it was. Spanner does not forgive it: measured on
// the PGAdapter emulator v0.55.2, `DEFAULT '7'` on a bigint column is `Error
// parsing the default value ...: Expected type INT64; found STRING`, and
// `DEFAULT 'true'` on a boolean is the same refusal for BOOL. A quoted
// literal is also simply wrong about what it says, on every engine of the
// PostgreSQL family. The decision is made from the column's declared type
// rather than from the dialect.
func Typed(columnType, value string, quote func(string) string) string {
	trimmed := strings.TrimSpace(value)
	if IsSQLLiteral(trimmed) {
		return trimmed
	}
	if bare, unquoted := bareLiteral(columnType, trimmed); unquoted {
		return bare
	}
	return quote(value)
}

// ForAffinity returns value in the form a SQLite column of affinity takes: a
// value already written as a literal as it is, a number or a boolean bare on a
// column that stores numbers, and any other value in quotes.
//
// Quoting everything hides most of its own damage, because SQLite converts on
// the way in: a numeric-looking string on an INTEGER-affinity column becomes a
// number, so `DEFAULT '7'` stores 7. `true` is not numeric-looking, so
// `DEFAULT 'true'` stores the TEXT "true" on a column meant to hold 1.
// Measured by inserting a row into two databases built from one HCL document,
// one by the pinned Atlas community binary and one through ptah-compat:
//
//	pinned binary   active = 1        typeof = integer
//	ptah-compat     active = 'true'   typeof = text
//
// so `WHERE active = 1` matched a row in the first and none in the second
// (stokaro/ptah#2092). This is stokaro/ptah#2073 for the SQLite renderer.
//
// The decision is the column's AFFINITY rather than its declared name, because
// affinity is what SQLite converts by: `BOOLEAN`, `INT` and `NUMERIC` all store
// a number and all reach here under different spellings. A TEXT or BLOB
// affinity keeps the quotes, which is where the characters ARE the value.
//
// A boolean literal becomes 1 or 0 rather than the keyword. SQLite has
// understood `true` since 3.23, and the numbers are what the column holds
// either way -- writing them keeps the DDL readable by an older SQLite than
// Ptah otherwise requires.
//
// The renderer asks it of a DEFAULT clause and the planner of the value a table
// rebuild copies in place of a null, so both write one default one way.
func ForAffinity(affinity, value string) string {
	trimmed := strings.TrimSpace(value)
	if IsQuotedString(trimmed) {
		return trimmed
	}
	if affinity != "TEXT" && affinity != "BLOB" {
		switch strings.ToLower(trimmed) {
		case "true":
			return "1"
		case "false":
			return "0"
		}
		if IsPlainNumber(trimmed) {
			return trimmed
		}
	}
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// bareLiteral answers with the unquoted spelling of a default whose column
// type takes one, and reports whether the type does.
//
// Anything it does not recognize keeps the quoted form, which is what every
// default got before: a type this does not classify is not a type whose bare
// literal syntax is known, and guessing there would produce DDL the server
// refuses rather than DDL it merely tolerates.
func bareLiteral(columnType, value string) (string, bool) {
	switch base := baseTypeName(columnType); {
	case booleanTypeNames[base]:
		lowered := strings.ToLower(value)
		return lowered, lowered == "true" || lowered == "false"
	case numericTypeNames[base]:
		return value, IsPlainNumber(value)
	default:
		return "", false
	}
}

// baseTypeName strips a size, a precision and any array suffix, so that
// `numeric(18,2)` classifies the same way `numeric` does.
//
// An array type is deliberately NOT reduced to its element: `integer[]` takes a
// default like `{1,2}` or `ARRAY[1,2]`, neither of which is a bare number.
func baseTypeName(columnType string) string {
	base := strings.TrimSpace(strings.ToLower(columnType))
	if open := strings.IndexByte(base, '('); open >= 0 {
		base = strings.TrimSpace(base[:open])
	}
	return base
}

// booleanTypeNames and numericTypeNames are the types whose literals need no
// quotes, in every spelling the PostgreSQL family's engines accept.
var (
	booleanTypeNames = map[string]bool{"bool": true, "boolean": true}
	numericTypeNames = map[string]bool{
		"smallint": true, "integer": true, "int": true, "bigint": true,
		"int2": true, "int4": true, "int8": true,
		"decimal": true, "numeric": true,
		"real": true, "double precision": true, "float": true,
		"float4": true, "float8": true,
	}
)

// IsPlainNumber reports whether value is a decimal number written the way SQL
// writes one.
//
// It is a hand-rolled check rather than strconv.ParseFloat because ParseFloat
// accepts `NaN`, `Inf` and `0x1p-2`, and PostgreSQL takes none of those as a
// bare default -- `NaN` has to be `'NaN'::numeric`. A value this refuses simply
// keeps its quotes.
func IsPlainNumber(value string) bool {
	digits := strings.TrimLeft(value, "+-")
	if digits == "" || digits != value && len(value)-len(digits) > 1 {
		return false
	}
	mantissa, exponent, hasExponent := cutExponent(digits)
	if hasExponent && !isDigits(strings.TrimLeft(exponent, "+-")) {
		return false
	}
	whole, fraction, hasPoint := strings.Cut(mantissa, ".")
	if !hasPoint {
		return isDigits(whole)
	}
	if whole == "" {
		return isDigits(fraction)
	}
	return isDigits(whole) && (fraction == "" || isDigits(fraction))
}

// cutExponent splits a mantissa from an `e`-notation exponent.
func cutExponent(value string) (mantissa, exponent string, found bool) {
	for i := range len(value) {
		if value[i] == 'e' || value[i] == 'E' {
			return value[:i], value[i+1:], true
		}
	}
	return value, "", false
}

// isDigits reports whether every byte is a decimal digit, and that there is at
// least one.
func isDigits(value string) bool {
	if value == "" {
		return false
	}
	for i := range len(value) {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
	}
	return true
}

// IsBinaryString reports whether value is a bit string such as b'101' or a
// hexadecimal string such as x'61', in either case, or MySQL's 0x61 or 0b101.
// Each is a literal the server stores as written, not an expression.
func IsBinaryString(value string) bool {
	_, ok := HexString(value)
	if ok {
		return true
	}
	lower := strings.ToLower(strings.TrimSpace(value))
	if bits, found := strings.CutPrefix(lower, "0b"); found {
		return bits != "" && strings.Trim(bits, "01") == ""
	}
	return len(lower) >= 3 && strings.HasPrefix(lower, "b'") && strings.HasSuffix(lower, "'") &&
		strings.Trim(lower[2:len(lower)-1], "01") == ""
}

// HexString returns a hexadecimal string, x'61' or 0x61 in either case, as
// x'61' with lower-case digits: MariaDB reports a binary default that way, and
// MySQL as 0x61. MySQL reads 0xabc as 0x0abc, so an odd count of digits gains
// the leading zero. ok is false for anything else.
func HexString(value string) (canonical string, ok bool) {
	lower := strings.ToLower(strings.TrimSpace(value))
	var digits string
	switch {
	case strings.HasPrefix(lower, "0x"):
		digits = lower[2:]
	case len(lower) >= 3 && strings.HasPrefix(lower, "x'") && strings.HasSuffix(lower, "'"):
		digits = lower[2 : len(lower)-1]
	default:
		return "", false
	}
	if strings.Trim(digits, "0123456789abcdef") != "" {
		return "", false
	}
	if len(digits)%2 == 1 {
		digits = "0" + digits
	}
	return "x'" + digits + "'", true
}

// QuotedName returns the name token spells where it is one quoted name, "x",
// `x` or [x], with a doubled closing quote read as one. ok is false for
// anything else, a name with more text after it included.
func QuotedName(token string) (name string, ok bool) {
	if len(token) < 2 {
		return "", false
	}
	var closing byte
	switch token[0] {
	case '"', '`':
		closing = token[0]
	case '[':
		closing = ']'
	default:
		return "", false
	}
	if token[len(token)-1] != closing {
		return "", false
	}
	body := token[1 : len(token)-1]
	var b strings.Builder
	for i := 0; i < len(body); i++ {
		if body[i] == closing {
			// A closing quote inside the name is doubled. A bracket has no
			// doubled form: the first one ends the name.
			if closing == ']' || i+1 >= len(body) || body[i+1] != closing {
				return "", false
			}
			i++
		}
		b.WriteByte(body[i])
	}
	return b.String(), true
}

// SQLiteString returns the string literal SQLite reads value as, where value is
// a quoted name or a bare word alone: SQLite takes DEFAULT "new", DEFAULT [new]
// and DEFAULT new as the string 'new' (measured on 3.55), and its catalog
// keeps each as written. ok is false for a keyword such as CURRENT_TIMESTAMP,
// and for a literal, a number or an expression.
func SQLiteString(value string) (literal string, ok bool) {
	trimmed := strings.TrimSpace(value)
	name, ok := QuotedName(trimmed)
	if !ok {
		if !isSQLiteBareString(trimmed) {
			return "", false
		}
		name = trimmed
	}
	return "'" + strings.ReplaceAll(name, "'", "''") + "'", true
}

// isSQLiteBareString reports whether word is an identifier that SQLite reads as
// a string where a default writes it alone. Every character outside ASCII is a
// name character in SQLite.
func isSQLiteBareString(word string) bool {
	switch strings.ToUpper(word) {
	case "", "NULL", "TRUE", "FALSE", "CURRENT_TIME", "CURRENT_DATE", "CURRENT_TIMESTAMP":
		return false
	}
	for i, r := range word {
		if r == '_' || r >= utf8.RuneSelf || unicode.IsLetter(r) {
			continue
		}
		if i == 0 || !unicode.IsDigit(r) && r != '$' {
			return false
		}
	}
	return true
}
