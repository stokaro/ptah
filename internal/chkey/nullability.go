package chkey

import (
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/schemacapture"
	"ptah.run/internal/chtype"
	"ptah.run/internal/lexer"
	"ptah.run/internal/schemaprep"
)

// KeyNotNullColumns returns the columns of columns that a MergeTree table
// whose ORDER BY is orderBy, whose PRIMARY KEY is primaryKey and whose
// SETTINGS clause is settings cannot hold as Nullable: those either key clause
// holds as an element of its own. Such an element is a column alone, in
// parentheses or followed by ASC or DESC, in a clause written bare, in
// parentheses or as tuple(...).
//
// ClickHouse checks the type of each key element rather than the columns an
// element reads. Measured on 26.3, `ORDER BY (id, d)` over d Nullable(Date)
// answers `Sorting key contains nullable columns`, and so does `ORDER BY (id,
// toYYYYMM(d))`, whose result is Nullable too; `ORDER BY (id, ifNull(d,
// toDate('1970-01-01')))`, coalesce, assumeNotNull and isNull are accepted. An
// element that is an expression is left to the server, which refuses it by
// itself where its type is Nullable. A table whose settings turn
// allow_nullable_key on accepts a Nullable element, so none of its columns is
// returned.
func KeyNotNullColumns(orderBy, primaryKey, settings string, columns []string) map[string]bool {
	result := make(map[string]bool)
	if AllowsNullableKey(settings) {
		return result
	}
	known := make(map[string]string, len(columns))
	for _, column := range columns {
		known[unquote(column)] = column
	}
	for _, clause := range []string{orderBy, primaryKey} {
		for _, element := range listElements(unwrapList(significantTokens(clause))) {
			if name, found := known[bareColumn(element)]; found {
				result[name] = true
			}
		}
	}
	return result
}

// AllowsNullableKey reports whether settings, the body of a table's SETTINGS
// clause, turns allow_nullable_key on: `allow_nullable_key = 1` or `= true`,
// the value quoted or not and in any case, as the server reads it. A clause
// that does not read as `name = value` entries, and any other value, leave it
// off, which is the server's default.
func AllowsNullableKey(settings string) bool {
	for _, entry := range listElements(significantTokens(settings)) {
		if len(entry) != 3 || !isIdentifier(entry[0]) || unquote(entry[0].Value) != "allow_nullable_key" || !entry[1].MatchOperatorValue("=") {
			continue
		}
		value := strings.ToLower(strings.Trim(entry[2].Value, `'`))
		return value == "1" || value == "true"
	}
	return false
}

// Nullability returns the nullability a ClickHouse table created from
// declaration holds each declared column with, where it differs from the
// nullability the column declares. orderBy, primaryKey and settings are the
// table's effective clauses, the ones its CREATE TABLE writes.
//
// It answers as the renderer writes the column (internal/chcolumn and the
// CREATE TABLE renderer). A column whose type admits NULL, such as
// Nullable(T) written as raw SQL, holds NULL whatever it declares: the
// renderer keeps the type as written. Any other column is NOT NULL when the
// key holds it as an element of its own ([KeyNotNullColumns]) or when it
// declares itself a primary-key column, which the renderer never wraps in
// Nullable. Every other column holds the nullability it declares.
func Nullability(declaration schemacapture.TableDeclaration, orderBy, primaryKey, settings string) map[string]bool {
	names := make([]string, 0, len(declaration.Fields))
	for _, field := range declaration.Fields {
		names = append(names, field.Name)
	}
	keyed := KeyNotNullColumns(orderBy, primaryKey, settings, names)
	tableLevel := schemaprep.NeedsPrimaryKeyConstraint(declaration.Table, declaration.Fields)
	result := make(map[string]bool)
	for _, field := range declaration.Fields {
		columnKey := field.Primary && (!tableLevel || !slices.Contains(declaration.Table.PrimaryKey, field.Name))
		nullable := field.Nullable
		switch {
		case chtype.AdmitsNull(schemaprep.EffectiveFieldForPlatform(field, platform.ClickHouse).Type):
			nullable = true
		case keyed[field.Name] || columnKey:
			nullable = false
		}
		if nullable != field.Nullable {
			result[field.Name] = nullable
		}
	}
	return result
}

// unwrapList returns the elements of a key clause written in parentheses or
// as tuple(...) without them, and any other clause as it is.
func unwrapList(tokens []lexer.Token) []lexer.Token {
	if len(tokens) > 2 && isIdentifier(tokens[0]) && strings.EqualFold(tokens[0].Value, "tuple") && tokens[1].MatchOperatorValue("(") &&
		closingParenthesis(tokens, 1) == len(tokens)-1 {
		return tokens[2 : len(tokens)-1]
	}
	if len(tokens) > 1 && tokens[0].MatchOperatorValue("(") && closingParenthesis(tokens, 0) == len(tokens)-1 {
		return tokens[1 : len(tokens)-1]
	}
	return tokens
}

// listElements splits tokens at the commas outside any parentheses or
// brackets. A list with no tokens has no elements.
func listElements(tokens []lexer.Token) [][]lexer.Token {
	if len(tokens) == 0 {
		return nil
	}
	var elements [][]lexer.Token
	depth, start := 0, 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("(") || token.MatchOperatorValue("["):
			depth++
		case token.MatchOperatorValue(")") || token.MatchOperatorValue("]"):
			depth--
		case depth == 0 && token.MatchOperatorValue(","):
			elements = append(elements, tokens[start:i])
			start = i + 1
		}
	}
	return append(elements, tokens[start:])
}

// bareColumn returns the name an element spells when it is a column alone, in
// any number of parentheses and followed by an optional ASC or DESC, read the
// way [unquote] reads it, and empty for any other element.
func bareColumn(element []lexer.Token) string {
	if n := len(element); n > 1 && isIdentifier(element[n-1]) &&
		(strings.EqualFold(element[n-1].Value, "ASC") || strings.EqualFold(element[n-1].Value, "DESC")) {
		element = element[:n-1]
	}
	for len(element) > 2 && element[0].MatchOperatorValue("(") && closingParenthesis(element, 0) == len(element)-1 {
		element = element[1 : len(element)-1]
	}
	if len(element) != 1 || !isIdentifier(element[0]) {
		return ""
	}
	return unquote(element[0].Value)
}

// closingParenthesis returns the position of the parenthesis that closes the
// one at open, or -1 when none does.
func closingParenthesis(tokens []lexer.Token, open int) int {
	depth := 0
	for i := open; i < len(tokens); i++ {
		switch {
		case tokens[i].MatchOperatorValue("("):
			depth++
		case tokens[i].MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}
