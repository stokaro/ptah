package chkey

import (
	"slices"
	"strconv"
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
	known := knownColumns(columns)
	for _, clause := range []string{orderBy, primaryKey} {
		for _, element := range listElements(unwrapList(significantTokens(clause))) {
			if name, found := known[bareColumn(element)]; found {
				result[name] = true
			}
		}
	}
	return result
}

// NullableReadColumns returns the columns of columns whose NULL can reach an
// element of clause, a key clause of a MergeTree table whose SETTINGS clause
// is settings: those an element reads outside every position that absorbs
// NULL. The argument of isNull, isNotNull and assumeNotNull absorbs NULL, and
// so does every argument of ifNull and coalesce but the last, whose NULL
// passes through. A column an element holds on its own is read outside any
// such position.
//
// Measured on 26.3, the server answers `Sorting key contains nullable
// columns` for `toYYYYMM(d)`, `n + 1`, `ifNull(n, 0) + n`, `ifNull(n, m)`,
// `ifNull(n, toInt32(m))` and `(d, n)` over Nullable columns, and accepts
// `ifNull(n, 0) + 1`, `toYYYYMM(ifNull(d, toDate(0)))`, `coalesce(n, m, 0)`,
// `isNull(d)`, `isNotNull(d)` and `assumeNotNull(d)`. A function outside that
// list counts as passing NULL through, whatever it returns. A table whose
// settings turn allow_nullable_key on accepts a Nullable element, so none of
// its columns is returned.
func NullableReadColumns(clause, settings string, columns []string) map[string]bool {
	result := make(map[string]bool)
	if AllowsNullableKey(settings) {
		return result
	}
	readOutsideAbsorption(significantTokens(clause), false, knownColumns(columns), result)
	return result
}

// readOutsideAbsorption adds to result each column of known that tokens read
// outside a position that absorbs NULL; absorbed says whether tokens sit
// inside one.
func readOutsideAbsorption(tokens []lexer.Token, absorbed bool, known map[string]string, result map[string]bool) {
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		if !isIdentifier(token) {
			continue
		}
		if i+1 >= len(tokens) || !tokens[i+1].MatchOperatorValue("(") {
			if name, found := known[unquote(token.Value)]; found && !absorbed {
				result[name] = true
			}
			continue
		}
		end := closingParenthesis(tokens, i+1)
		if end < 0 {
			end = len(tokens)
		}
		arguments := listElements(tokens[i+2 : end])
		// passing counts the arguments, from the last, whose NULL reaches
		// the call's result.
		passing := len(arguments)
		switch strings.ToLower(token.Value) {
		case "isnull", "isnotnull", "assumenotnull":
			passing = 0
		case "ifnull", "coalesce":
			passing = 1
		}
		for j, argument := range arguments {
			readOutsideAbsorption(argument, absorbed || j < len(arguments)-passing, known, result)
		}
		i = end
	}
}

// AllowsNullableKey reports whether settings, the body of a table's SETTINGS
// clause, turns allow_nullable_key on, reading the value as the server reads
// a bool. A quoted value is on when it is '1' or 'true' in any case; an
// unquoted one when it is true in any case or a number other than zero. The
// last entry that names the setting decides. A clause that does not read as
// `name = value` entries leaves the setting off, which is the server's
// default.
//
// Measured on 26.3, the server takes `01`, `+1`, `1.0`, `1e0`, `0.5`,
// `true`, `'1'`, `'TRUE'` and `'True'` as on, refuses `'01'`, `'1.0'`,
// `' 1'`, `'yes'`, `'on'`, `2` and `-1`, and stores a repeated entry as
// written, the last one in effect.
func AllowsNullableKey(settings string) bool {
	allowed := false
	for _, entry := range listElements(significantTokens(settings)) {
		if len(entry) < 3 || !isIdentifier(entry[0]) || unquote(entry[0].Value) != "allow_nullable_key" || !entry[1].MatchOperatorValue("=") {
			continue
		}
		var value strings.Builder
		for _, token := range entry[2:] {
			value.WriteString(token.Value)
		}
		text := strings.ToLower(value.String())
		if quoted, found := strings.CutPrefix(text, "'"); found {
			quoted = strings.TrimSuffix(quoted, "'")
			allowed = quoted == "1" || quoted == "true"
			continue
		}
		number, err := strconv.ParseFloat(text, 64)
		allowed = text == "true" || (err == nil && number != 0)
	}
	return allowed
}

// knownColumns maps the name each of columns spells, read the way [unquote]
// reads it, to the column.
func knownColumns(columns []string) map[string]string {
	known := make(map[string]string, len(columns))
	for _, column := range columns {
		known[unquote(column)] = column
	}
	return known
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
// as tuple(...) without them, and any other clause as it is. A wrapper whose
// one element is itself a wrapped list is removed too: measured on 26.3, the
// server reads ORDER BY ((id, d)) and ORDER BY tuple((id, d)) as (id, d).
func unwrapList(tokens []lexer.Token) []lexer.Token {
	for {
		inner := unwrapOnce(tokens)
		if len(inner) == len(tokens) || len(listElements(inner)) != 1 {
			return inner
		}
		tokens = inner
	}
}

// unwrapOnce removes one wrapper, parentheses or tuple(...), around the whole
// of tokens, and returns any other list as it is.
func unwrapOnce(tokens []lexer.Token) []lexer.Token {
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
