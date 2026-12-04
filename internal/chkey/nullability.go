package chkey

import (
	"maps"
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
// passes through, and an operand IS [NOT] NULL tests. A column an element
// holds on its own is read outside any such position.
//
// Measured on 26.3, the server answers `Sorting key contains nullable
// columns` for `toYYYYMM(d)`, `n + 1`, `ifNull(n, 0) + n`, `ifNull(n, m)`,
// `ifNull(n, toInt32(m))` and `(d, n)` over Nullable columns, and accepts
// `ifNull(n, 0) + 1`, `toYYYYMM(ifNull(d, toDate(0)))`, `coalesce(n, m, 0)`,
// `isNull(d)`, `isNotNull(d)`, `assumeNotNull(d)`, `d IS NULL` and `d IS NOT
// NULL`. A function outside that list counts as passing NULL through,
// whatever it returns. A table whose settings turn allow_nullable_key on
// accepts a Nullable element, so none of its columns is returned.
func NullableReadColumns(clause, settings string, columns []string) map[string]bool {
	reach := nullReach{known: knownColumns(columns), columns: make(map[string]bool)}
	if !AllowsNullableKey(settings) {
		reach.read(significantTokens(clause))
	}
	return reach.columns
}

// NullSources returns what makes an element of clause, a key clause of a
// MergeTree table whose SETTINGS clause is settings, Nullable whatever the
// columns it reads: a call of nullIf or toNullable, of a function whose name
// ends in OrNull, or of the type constructor Nullable a cast names, and the
// NULL literal, each where its NULL reaches the element as
// [NullableReadColumns] reads it. Each is spelled as written, in the order the
// clause holds them. A table whose settings turn allow_nullable_key on gets
// none.
//
// Measured on 26.3 over an Int32 column k, the server answers `Sorting key
// contains nullable columns` for `nullIf(k, 0)`, `toNullable(k)`,
// `toInt32OrNull(toString(k))`, `accurateCastOrNull(k, 'Int8')`,
// `CAST(k AS Nullable(Int32))`, `CAST(k, 'Nullable(Int32)')`,
// `k::Nullable(Int32)`, `if(k > 0, k, NULL)` and `multiIf(k > 0, k, NULL)`,
// and accepts `ifNull(nullIf(k, 0), 0)`, `nullIf(k, 0) IS NULL` and
// `toInt32OrZero(toString(k))`.
func NullSources(clause, settings string) []string {
	reach := nullReach{columns: make(map[string]bool)}
	if !AllowsNullableKey(settings) {
		reach.read(significantTokens(clause))
	}
	return reach.sources
}

// nullReach collects what a key clause reads where its NULL reaches an
// element: the columns of known, and the sources of a NULL no column holds.
type nullReach struct {
	known   map[string]string
	columns map[string]bool
	sources []string
}

// read walks tokens, the value of an element or of an argument whose NULL
// reaches one. Nothing inside an argument that absorbs NULL reaches it, so
// such an argument is not read, and neither is an operand IS [NOT] NULL tests.
func (r *nullReach) read(tokens []lexer.Token) {
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		switch {
		case token.MatchOperatorValue("("):
			// The tokens inside the group are read as the loop goes on,
			// unless IS [NOT] NULL tests the whole group.
			if end := closingParenthesis(tokens, i); end >= 0 {
				if tested := nullTestEnd(tokens, end+1); tested >= 0 {
					i = tested
				}
			}
		case !isIdentifier(token) && !strings.EqualFold(token.Value, "NULL"):
		case i+1 < len(tokens) && tokens[i+1].MatchOperatorValue("("):
			i = r.readCall(tokens, i)
		default:
			i = r.readName(tokens, i)
		}
	}
}

// readName reads the name or the NULL at tokens[i], and returns the index of
// the last token it took.
func (r *nullReach) readName(tokens []lexer.Token, i int) int {
	if tested := nullTestEnd(tokens, i+1); tested >= 0 {
		return tested
	}
	token := tokens[i]
	if strings.EqualFold(token.Value, "NULL") && token.Type != lexer.TokenString {
		r.sources = append(r.sources, token.Value)
	} else if name, found := r.known[unquote(token.Value)]; found {
		r.columns[name] = true
	}
	return i
}

// readCall reads the call whose name is tokens[i], and returns the index of
// the last token it took.
func (r *nullReach) readCall(tokens []lexer.Token, i int) int {
	end := closingParenthesis(tokens, i+1)
	if end < 0 {
		end = len(tokens)
	}
	if tested := nullTestEnd(tokens, end+1); tested >= 0 {
		return tested
	}
	name := strings.ToLower(tokens[i].Value)
	if name == "nullif" || name == "tonullable" || name == "nullable" || strings.HasSuffix(name, "ornull") {
		r.sources = append(r.sources, tokens[i].Value)
		return end
	}
	arguments := listElements(tokens[i+2 : end])
	if last := len(arguments) - 1; name == "cast" && last > 0 && len(arguments[last]) == 1 && nullableTypeName(arguments[last][0]) {
		// CAST(x, 'Nullable(T)') names the type as a string.
		r.sources = append(r.sources, arguments[last][0].Value)
		return end
	}
	// passing counts the arguments, from the last, whose NULL reaches the
	// call's result.
	passing := len(arguments)
	switch name {
	case "isnull", "isnotnull", "assumenotnull":
		passing = 0
	case "ifnull", "coalesce":
		passing = min(passing, 1)
	}
	for _, argument := range arguments[len(arguments)-passing:] {
		r.read(argument)
	}
	return end
}

// nullableTypeName reports whether token is a string that names a type that
// holds NULL: Nullable(T) or LowCardinality(Nullable(T)), in any case.
func nullableTypeName(token lexer.Token) bool {
	if token.Type != lexer.TokenString || !strings.HasPrefix(token.Value, "'") {
		return false
	}
	text := strings.ToLower(strings.Join(strings.Fields(strings.Trim(token.Value, "'")), ""))
	return strings.HasPrefix(text, "nullable(") || strings.HasPrefix(text, "lowcardinality(nullable(")
}

// nullTestEnd returns the index of the NULL that closes an IS NULL or IS NOT
// NULL starting at tokens[start], and -1 where none starts there. Measured on
// 26.3, the server accepts `d IS NULL` and `d IS NOT NULL` as key elements
// over a Nullable d.
func nullTestEnd(tokens []lexer.Token, start int) int {
	if start >= len(tokens) || !tokens[start].MatchIdentifierValue("IS") {
		return -1
	}
	next := start + 1
	if next < len(tokens) && tokens[next].MatchIdentifierValue("NOT") {
		next++
	}
	if next >= len(tokens) || !strings.EqualFold(tokens[next].Value, "NULL") || tokens[next].Type == lexer.TokenString {
		return -1
	}
	return next
}

// AllowsNullableKey reports whether settings, the body of a table's SETTINGS
// clause, turns allow_nullable_key on, reading the value as the server reads
// a bool. A quoted value is on when it is '1' or 'true' in any case; an
// unquoted one when it is true in any case or a number other than zero. The
// last entry that names the setting decides. A clause that does not read as
// `name = value` entries leaves the setting off, which is the server's
// default.
//
// Measured on 26.3, the server takes `01`, `+1`, `0x1`, `1.0`, `1e0`,
// `0.5`, `true`, `'1'`, `'TRUE'` and `'True'` as on, refuses `'01'`,
// `'1.0'`, `' 1'`, `'yes'`, `'on'`, `2`, `-1`, `nan` and `inf`, and stores a
// repeated entry as written, the last one in effect. A value the server
// refuses fails loudly where it is set, so reading it as on costs nothing.
func AllowsNullableKey(settings string) bool {
	allowed, _ := nullableKeySetting(settings)
	return allowed
}

// nullableKeySetting reads settings as [AllowsNullableKey] does, and reports
// as well whether an entry names allow_nullable_key.
func nullableKeySetting(settings string) (allowed, stated bool) {
	for _, entry := range listElements(significantTokens(settings)) {
		if len(entry) < 3 || !isIdentifier(entry[0]) || unquote(entry[0].Value) != "allow_nullable_key" || !entry[1].MatchOperatorValue("=") {
			continue
		}
		var value strings.Builder
		for _, token := range entry[2:] {
			value.WriteString(token.Value)
		}
		text := strings.ToLower(value.String())
		stated = true
		if quoted, found := strings.CutPrefix(text, "'"); found {
			quoted = strings.TrimSuffix(quoted, "'")
			allowed = quoted == "1" || quoted == "true"
			continue
		}
		allowed = text == "true" || nonzeroNumber(text)
	}
	return allowed, stated
}

// KeyHoldsNull reports whether a key element of orderBy can be NULL where
// allow_nullable_key is off: an element that introduces NULL itself
// ([NullSources]), or a column nullable maps to true that the key holds as an
// element of its own or reads where its NULL reaches an element. nullable
// maps each column of the table to whether its type holds NULL. PRIMARY KEY
// is a prefix of ORDER BY, so orderBy holds every key element.
func KeyHoldsNull(orderBy string, nullable map[string]bool) bool {
	if len(NullSources(orderBy, "")) != 0 {
		return true
	}
	// A column the key holds as an element of its own is among those whose
	// NULL reaches an element.
	for column := range NullableReadColumns(orderBy, "", slices.Sorted(maps.Keys(nullable))) {
		if nullable[column] {
			return true
		}
	}
	return false
}

// DependsOnServerNullableKey reports whether a MergeTree table whose SETTINGS
// clause is settings and whose sorting key is orderBy needs allow_nullable_key
// and takes it from the server's merge_tree default: settings names no
// allow_nullable_key, and the key holds an element that can be NULL
// ([KeyHoldsNull]).
//
// Measured on 26.3 with `<merge_tree><allow_nullable_key>1</allow_nullable_key>`
// in the server configuration, a table created with a Nullable key element
// and no SETTINGS entry for it lists no allow_nullable_key in
// system.tables.engine_full, while the same CREATE TABLE fails on a server
// without the default. Stating the setting makes the dependency part of the
// table's description, so a description read from such a server creates the
// table on any server, and a declaration that states it compares unchanged
// ([WithNullableKey]).
func DependsOnServerNullableKey(settings, orderBy string, nullable map[string]bool) bool {
	_, stated := nullableKeySetting(settings)
	return !stated && KeyHoldsNull(orderBy, nullable)
}

// WithNullableKey returns settings, the body of a SETTINGS clause, with
// `allow_nullable_key = 1` appended.
func WithNullableKey(settings string) string {
	if strings.TrimSpace(settings) == "" {
		return "allow_nullable_key = 1"
	}
	return settings + ", allow_nullable_key = 1"
}

// nonzeroNumber reports whether text is a number other than zero, written as
// an integer in any base Go's literals take, such as 0x1, or as a decimal.
func nonzeroNumber(text string) bool {
	if integer, err := strconv.ParseInt(text, 0, 64); err == nil {
		return integer != 0
	}
	number, err := strconv.ParseFloat(text, 64)
	return err == nil && number != 0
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
