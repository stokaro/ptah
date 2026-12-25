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
		for _, element := range listElements(unwrapList(columnTokens(clause, known))) {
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
// NULL. These positions absorb it: the argument of isNull, isNotNull,
// assumeNotNull, isZeroOrNull, has, isNotDistinctFrom and isDistinctFrom,
// every argument of ifNull and coalesce but the last, the condition of if, the
// conditions of multiIf and CASE, the operand and the WHEN values of CASE x
// WHEN and caseWithExpression, the condition of the ternary ?:, and the
// operand of a cast to a type that is not Nullable. So do the operands of IS
// [NOT] NULL, <=> and IS [NOT] DISTINCT FROM where that operator groups them,
// by ClickHouse's precedence: `n <=> 0 = m` is `(n <=> 0) = m`, which m makes
// Nullable, and `n + 1 IS NULL` is `(n + 1) IS NULL`, which is never NULL. A
// column an element holds on its own is read outside any such position.
//
// Measured on 26.3, the server answers `Sorting key contains nullable
// columns` for `toYYYYMM(d)`, `n + 1`, `ifNull(n, 0) + n`, `ifNull(n, m)`,
// `ifNull(n, toInt32(m))`, `(d, n)`, `n = 1`, `if(n > 0, n, 0)` and
// `CASE WHEN n > 0 THEN n ELSE 0 END` over Nullable columns, and accepts
// `ifNull(n, 0) + 1`, `toYYYYMM(ifNull(d, toDate(0)))`, `coalesce(n, m, 0)`,
// `isNull(d)`, `assumeNotNull(d)`, `d IS NOT NULL`, `if(n > 0, 1, 0)`,
// `n::Int32`, `n <=> 1` and `n + 1 IS NULL`, and refuses `n <=> 0 = m`,
// `n <=> 0 ? m : 0` and `n <=> 1 BETWEEN m AND 2`. A function outside that
// list counts as passing
// NULL through, whatever it returns. A table whose settings turn
// allow_nullable_key on accepts a Nullable element, so none of its columns is
// returned.
func NullableReadColumns(clause, settings string, columns []string) map[string]bool {
	reach := nullReach{known: knownColumns(columns), columns: make(map[string]bool)}
	if !AllowsNullableKey(settings) {
		reach.read(columnTokens(clause, reach.known))
	}
	return reach.columns
}

// NullSources returns what makes an element of clause, a key clause of a
// MergeTree table whose SETTINGS clause is settings, Nullable whatever the
// columns it reads: a call of nullIf or toNullable, of a function whose name
// ends in OrNull, a cast to a type that holds NULL, and the NULL literal, each
// where its NULL reaches the element as [NullableReadColumns] reads it. Each
// is spelled as written, a cast as the type it names, in the order the clause
// holds them. A table whose settings turn allow_nullable_key on gets none.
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
// element: the columns of known, the sources of a NULL no column holds, and,
// where types maps the columns to their types, the values that hold NULL
// inside them ([ElementNullSources]). scalar counts the calls being read whose
// result holds no NULL that sits inside their argument ([scalarOverValues]).
type nullReach struct {
	known    map[string]string
	types    map[string]string
	columns  map[string]bool
	sources  []string
	elements []string
	scalar   int
}

// read reads tokens, a list of values each of which reaches an element: the
// elements of a key clause, the expressions of a group, or an argument whose
// NULL passes through.
func (r *nullReach) read(tokens []lexer.Token) {
	for _, value := range splitTop(tokens, commaAt) {
		r.operations(value)
	}
}

// operations reads one value by the operator ClickHouse applies last, from
// the loosest: the ternary ?:, whose condition absorbs NULL as the condition
// of if does; OR and AND, which pass NULL on; IS [NOT] NULL, IS [NOT]
// DISTINCT FROM and <=>, whose value is never NULL; BETWEEN and the
// comparisons, which pass the NULL of every operand on. Measured on 26.3, the
// server stores `n <=> 0 = m` as `(n <=> 0) = m`, `n + 1 IS NULL` as
// `(n + 1) IS NULL`, `NOT n <=> m` as `NOT (n <=> m)` and `n IS NULL ? m : 0`
// as `if(n IS NULL, m, 0)`. NOT binds looser than all but the first two and
// passes NULL on, so a value it opens is read as the operator after it
// decides. A value without such an operator is read by [nullReach.walk].
func (r *nullReach) operations(tokens []lexer.Token) {
	if len(tokens) == 0 {
		return
	}
	if question := ternaryAt(tokens); question >= 0 {
		branches := tokens[question+1:]
		if colon := ternaryColon(branches); colon >= 0 {
			r.operations(branches[:colon])
			r.operations(branches[colon+1:])
		} else {
			r.walk(branches)
		}
		return
	}
	if parts := splitBoolean(tokens); len(parts) > 1 {
		for _, part := range parts {
			r.operations(part)
		}
		return
	}
	if testsNull(tokens) || distinctAt(tokens) {
		return
	}
	if start, end, nullSafe := comparisonAt(tokens); start >= 0 {
		if !nullSafe {
			r.operations(tokens[:start])
			r.operations(tokens[end+1:])
		}
		return
	}
	r.walk(tokens)
}

// walk reads the tokens of one part of a value. Nothing inside an argument
// that absorbs NULL reaches the element, so such an argument is not read, and
// neither is an operand IS [NOT] NULL tests or a cast takes to a type that
// holds no NULL.
func (r *nullReach) walk(tokens []lexer.Token) {
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		switch {
		case token.MatchOperatorValue("("):
			i = r.readGroup(tokens, i)
		case token.MatchIdentifierValue("CASE"):
			i = r.readCase(tokens, i)
		case !isIdentifier(token) && !strings.EqualFold(token.Value, "NULL"):
		case i+1 < len(tokens) && tokens[i+1].MatchOperatorValue("("):
			i = r.readCall(tokens, i)
		default:
			i = r.readName(tokens, i)
		}
	}
}

// readGroup reads the parenthesized group that opens at tokens[i], and returns
// the index of the last token it took.
func (r *nullReach) readGroup(tokens []lexer.Token, i int) int {
	end := closingParenthesis(tokens, i)
	if end < 0 {
		return i
	}
	if last, absorbed := r.postfix(tokens, end); absorbed {
		return last
	}
	r.read(tokens[i+1 : end])
	return end
}

// readName reads the name or the NULL at tokens[i], with the subscripts and
// tuple elements written after a column, and returns the index of the last
// token it took.
func (r *nullReach) readName(tokens []lexer.Token, i int) int {
	token := tokens[i]
	name, known := r.known[unquote(token.Value)]
	end, accesses := i, []chtype.Access(nil)
	if known {
		end, accesses = r.accessChain(tokens, i)
	}
	if last, absorbed := r.postfix(tokens, end); absorbed {
		return last
	}
	switch {
	case strings.EqualFold(token.Value, "NULL") && token.Type != lexer.TokenString:
		r.sources = append(r.sources, token.Value)
	case known:
		r.columns[name] = true
		r.element(tokenText(tokens[i:end+1]), r.types[name], accesses)
	}
	return end
}

// accessChain reads the subscripts in brackets and the tuple elements written
// .N or .name after the column at tokens[i], and returns the index of the last
// token they take. A subscript is read as a value too, since the NULL of a
// column it reads reaches the element. The lexer splits t.1 into t, a dot and
// 1, and reads the number as an identifier.
func (r *nullReach) accessChain(tokens []lexer.Token, i int) (end int, accesses []chtype.Access) {
	end = i
	for end+1 < len(tokens) {
		next := end + 1
		switch {
		case tokens[next].MatchOperatorValue("["):
			closing := closingBracket(tokens, next)
			if closing < 0 {
				return end, accesses
			}
			r.read(tokens[next+1 : closing])
			accesses = append(accesses, chtype.Access{Subscript: true})
			end = closing
		case tokens[next].MatchOperatorValue(".") && next+1 < len(tokens) && tokens[next+1].Type == lexer.TokenIdentifier:
			accesses = append(accesses, tupleAccess(tokens[next+1]))
			end = next + 1
		default:
			return end, accesses
		}
	}
	return end, accesses
}

// element records text, a value of the type typ taken out by accesses, where
// it holds NULL that reaches the element: a value that is NULL itself, such
// as arr[1] over an Array(Nullable(Int32)), and one that holds NULL inside
// it, such as the array itself, unless a call read around it returns no
// value that holds it ([scalarOverValues]). A column of a Nullable type read
// whole is among the reached columns instead. A type the reach does not know,
// or an access its type does not take, records nothing.
func (r *nullReach) element(text, typ string, accesses []chtype.Access) {
	if typ == "" {
		return
	}
	for _, access := range accesses {
		var ok bool
		if typ, ok = chtype.ElementType(typ, access); !ok {
			return
		}
	}
	nullable := chtype.AdmitsNull(typ)
	if nullable && len(accesses) > 0 || !nullable && r.scalar == 0 && chtype.HoldsNull(typ) {
		r.elements = append(r.elements, text)
	}
}

// readCall reads the call whose name is tokens[i], and returns the index of
// the last token it took.
//
// Measured on 26.3 over Nullable columns n and s, the server accepts as key
// elements the condition of if, the conditions of multiIf, the operand and the
// WHEN values of caseWithExpression, `CAST(n AS Int32)`, `CAST(n, 'Int32')`,
// isNotDistinctFrom, isDistinctFrom, isZeroOrNull and has, and refuses a
// branch of if or multiIf, a result of caseWithExpression, and `length(s)`,
// `toString(n)`, `n = 1`, `n IN (1, 2)`, `not(n)`, `greatest(n, 1)`,
// `tuple(n, 1)` and `[n]`.
func (r *nullReach) readCall(tokens []lexer.Token, i int) int {
	// A call its parenthesis does not close takes the rest of tokens.
	end, argumentsEnd := closingParenthesis(tokens, i+1), 0
	if end < 0 {
		end, argumentsEnd = len(tokens)-1, len(tokens)
	} else {
		argumentsEnd = end
	}
	last, absorbed := r.postfix(tokens, end)
	if absorbed {
		return last
	}
	name := strings.ToLower(tokens[i].Value)
	if name == "nullif" || name == "tonullable" || name == "nullable" || strings.HasSuffix(name, "ornull") {
		r.sources = append(r.sources, tokens[i].Value)
		return last
	}
	arguments := listElements(tokens[i+2 : argumentsEnd])
	switch name {
	case "cast", "_cast":
		r.readCast(arguments)
		return last
	case "arrayelement", "tupleelement":
		if column, accesses, ok := accessCall(tokens[i:end+1], r.known); ok {
			// The column is an array, a map or a tuple, which no type wraps
			// in Nullable, so only the element it gives can hold NULL.
			r.read(arguments[1])
			r.element(tokenText(tokens[i:end+1]), r.types[column], accesses)
			return last
		}
	}
	if typ, named := typeArgument(arguments); named && chtype.HoldsNull(typ) {
		r.sources = append(r.sources, typ)
	}
	if scalarOverValues[name] {
		r.scalar++
		defer func() { r.scalar-- }()
	}
	for index, argument := range arguments {
		if reachesResult(name, index, len(arguments)) {
			r.read(argument)
		}
	}
	return last
}

// scalarOverValues names, in lower case, the functions whose result holds no
// NULL that sits inside an array, a map or a tuple they take, though a
// Nullable argument still makes it Nullable. Measured on 26.3 over arr
// Array(Nullable(Int32)), t Tuple(a Nullable(Int32), b Int32) and m
// Map(String, Nullable(Int32)), the server accepts length(arr), empty(arr),
// notEmpty(arr), toString(arr), indexOf(arr, 1), countEqual(arr, 1),
// hasAny(arr, [1]), arrayStringConcat(arr), arrayUniq(arr),
// arrayDistinct(arr), toString(t), length(m) and mapKeys(m) as key elements,
// and the hash functions the list names over arr, t and m on 24.10, 26.3 and
// 26.11 alike. It refuses arraySort(arr), arrayReverse(arr), arrayCompact(arr),
// arrayMax(arr), arrayFirst(x -> 1, arr) and mapValues(m).
//
// A function this list does not name passes such a NULL on, so a key that
// calls it over such a value is refused until the table sets
// allow_nullable_key = 1, even where the server would accept it. Reading it
// the other way would let a key whose value holds NULL through, and a table
// read with it could not be created again from what Ptah writes.
var scalarOverValues = map[string]bool{
	"length": true, "empty": true, "notempty": true, "tostring": true, "indexof": true,
	"countequal": true, "hasany": true, "arraystringconcat": true, "mapkeys": true,
	"arrayuniq": true, "arraydistinct": true,
	"cityhash64": true, "siphash64": true, "siphash128": true, "xxhash32": true, "xxhash64": true, "xxh3": true,
	"murmurhash2_64": true, "murmurhash3_64": true, "farmhash64": true, "halfmd5": true,
}

// typeArgument returns the type a call names in a string as its last
// argument, and reports whether there is such an argument. Measured on 26.3,
// accurateCast(k, 'Nullable(Int32)') and JSONExtract(s, 'Nullable(Int32)')
// over columns that are not Nullable are refused as key elements, so a call
// that names a type holding NULL is a source of it.
func typeArgument(arguments [][]lexer.Token) (string, bool) {
	n := len(arguments)
	if n < 2 || len(arguments[n-1]) != 1 || arguments[n-1][0].Type != lexer.TokenString || !strings.HasPrefix(arguments[n-1][0].Value, "'") {
		return "", false
	}
	return strings.Trim(arguments[n-1][0].Value, "'"), true
}

// reachesResult reports whether the NULL of the argument at index, of count,
// reaches the result of a call of name, written in lower case. A function the
// list does not name passes the NULL of every argument through, whatever it
// returns.
func reachesResult(name string, index, count int) bool {
	last := index == count-1
	switch name {
	case "isnull", "isnotnull", "assumenotnull", "isnotdistinctfrom", "isdistinctfrom", "iszeroornull", "has":
		return false
	case "ifnull", "coalesce":
		return last
	case "if":
		return index > 0
	case "multiif":
		return index%2 == 1 || last
	case "casewithexpression":
		return index >= 2 && index%2 == 0 || last
	}
	return true
}

// readCast reads the arguments of a cast: a cast to a type that holds NULL is
// a source of it, written as the type, and a cast to any other type absorbs
// the NULL of its operand. A cast written in a form it does not read passes
// the NULL of every argument through.
func (r *nullReach) readCast(arguments [][]lexer.Token) {
	typ, ok := "", false
	if n := len(arguments); n == 2 && len(arguments[1]) == 1 && arguments[1][0].Type == lexer.TokenString && strings.HasPrefix(arguments[1][0].Value, "'") {
		typ, ok = strings.Trim(arguments[1][0].Value, "'"), true
	} else if n == 1 {
		for j, token := range arguments[0] {
			if j > 0 && token.MatchIdentifierValue("AS") {
				typ, ok = tokenText(arguments[0][j+1:]), true
				break
			}
		}
	}
	switch {
	case !ok:
		r.read(slices.Concat(arguments...))
	case chtype.HoldsNull(typ):
		r.sources = append(r.sources, typ)
	}
}

// readCase reads the CASE expression that opens at tokens[i], and returns the
// index of the END that closes it, or of the last token where none does. Its
// operand, its WHEN conditions and its WHEN values absorb NULL, and the NULL
// of a THEN or ELSE result reaches the value: measured on 26.3, `CASE WHEN n >
// 0 THEN 1 ELSE 0 END`, `CASE n WHEN 1 THEN 1 ELSE 0 END` and `CASE id WHEN n
// THEN 1 ELSE 0 END` are accepted as key elements, and `CASE WHEN n > 0 THEN n
// ELSE 0 END` is refused. The server stores the first as multiIf and the
// others as caseWithExpression.
func (r *nullReach) readCase(tokens []lexer.Token, i int) int {
	end := len(tokens) - 1
	for j, depth := i, 0; j < len(tokens); j++ {
		if depth += nesting(tokens[j]); depth == 0 {
			end = j
			break
		}
	}
	last, absorbed := r.postfix(tokens, end)
	if absorbed {
		return last
	}
	result, start := false, i+1
	for j, depth := i+1, 0; j <= end; j++ {
		boundary := j == end
		if !boundary {
			depth += nesting(tokens[j])
			boundary = depth == 0 && (tokens[j].MatchIdentifierValue("WHEN") || tokens[j].MatchIdentifierValue("THEN") || tokens[j].MatchIdentifierValue("ELSE"))
		}
		if !boundary {
			continue
		}
		if result {
			r.read(tokens[start:j])
		}
		result, start = tokens[j].MatchIdentifierValue("THEN") || tokens[j].MatchIdentifierValue("ELSE"), j+1
	}
	return last
}

// postfix reads the postfix operators after the operand that ends at
// tokens[end]: IS [NOT] NULL, and a cast written `::type`. It returns the index
// of the last token they take, and reports whether they leave a value whose
// NULL is not the operand's, so the operand is not read. A cast to a type that
// holds NULL is a source of it, written as the type. Measured on 26.3,
// `n::Int32` and `(n + 1)::Int32` are accepted as key elements over a Nullable
// n, and `n::Nullable(Int32)` is refused.
func (r *nullReach) postfix(tokens []lexer.Token, end int) (last int, absorbed bool) {
	source := ""
	for {
		if tested := nullTestEnd(tokens, end+1); tested >= 0 {
			end, absorbed, source = tested, true, ""
			continue
		}
		typeEnd, typ, found := castAfter(tokens, end+1)
		if !found {
			break
		}
		end, absorbed, source = typeEnd, true, ""
		if chtype.HoldsNull(typ) {
			source = typ
		}
	}
	if source != "" {
		r.sources = append(r.sources, source)
	}
	return end, absorbed
}

// castAfter reads a cast written `::type` that starts at tokens[start]. It
// returns the index of the last token of the type and the type as written, and
// reports false where none starts there. The lexer splits :: into two tokens.
func castAfter(tokens []lexer.Token, start int) (end int, typ string, found bool) {
	if start+2 >= len(tokens) || !tokens[start].MatchOperatorValue(":") || !tokens[start+1].MatchOperatorValue(":") || !isIdentifier(tokens[start+2]) {
		return 0, "", false
	}
	end = start + 2
	if end+1 < len(tokens) && tokens[end+1].MatchOperatorValue("(") {
		if closing := closingParenthesis(tokens, end+1); closing >= 0 {
			end = closing
		}
	}
	return end, tokenText(tokens[start+2 : end+1]), true
}

// ternaryAt returns the index of the ? of a ternary at the top level of
// tokens, and -1 where none is there.
func ternaryAt(tokens []lexer.Token) int {
	for j, depth := 0, 0; j < len(tokens); j++ {
		if depth += nesting(tokens[j]); depth == 0 && tokens[j].Value == "?" {
			return j
		}
	}
	return -1
}

// ternaryColon returns the index of the colon in tokens, what follows the ?
// of a ternary, that ends its first branch, and -1 where none does. The lexer
// gives the :: of a cast as two colons in a row, which no branch ends at.
// Measured on 26.3, a ternary nested in a branch without parentheses is a
// syntax error in a key, so the first colon alone ends the branch.
func ternaryColon(tokens []lexer.Token) int {
	for j, depth := 0, 0; j < len(tokens); j++ {
		depth += nesting(tokens[j])
		single := tokens[j].MatchOperatorValue(":") && (j == 0 || !tokens[j-1].MatchOperatorValue(":")) && (j+1 == len(tokens) || !tokens[j+1].MatchOperatorValue(":"))
		if depth == 0 && single {
			return j
		}
	}
	return -1
}

// splitBoolean splits tokens at each AND and OR outside every parenthesis,
// bracket and CASE expression, and leaves the separators out. The AND of
// BETWEEN x AND y joins the bounds of BETWEEN rather than two values, so it
// splits nothing.
func splitBoolean(tokens []lexer.Token) [][]lexer.Token {
	var parts [][]lexer.Token
	depth, start, between := 0, 0, 0
	for j, token := range tokens {
		depth += nesting(token)
		switch {
		case depth != 0:
		case token.MatchIdentifierValue("BETWEEN"):
			between++
		case token.MatchIdentifierValue("AND") && between > 0:
			between--
		case token.MatchIdentifierValue("AND") || token.MatchIdentifierValue("OR"):
			parts = append(parts, tokens[start:j])
			start = j + 1
		}
	}
	return append(parts, tokens[start:])
}

// testsNull reports whether tokens end with IS NULL or IS NOT NULL at their
// top level, which then tests everything before it: IS [NOT] NULL binds
// looser than every operator but NOT, AND, OR and the ternary. Measured on
// 26.3, `n + 1 IS NULL` and `d IS NOT NULL` are accepted as key elements over
// Nullable columns.
func testsNull(tokens []lexer.Token) bool {
	for j, depth := 0, 0; j < len(tokens); j++ {
		if depth += nesting(tokens[j]); depth == 0 && nullTestEnd(tokens, j) == len(tokens)-1 {
			return true
		}
	}
	return false
}

// distinctAt reports whether IS DISTINCT FROM or IS NOT DISTINCT FROM is at
// the top level of tokens. Each binds looser than BETWEEN and the
// comparisons, so a part that holds one, and none of the looser operators
// [nullReach.operations] reads first, is its value. Measured on 26.3,
// `n IS DISTINCT FROM 1` and `n IS NOT DISTINCT FROM 0 = m` are accepted as
// key elements over Nullable columns.
func distinctAt(tokens []lexer.Token) bool {
	for j, depth := 0, 0; j < len(tokens); j++ {
		if depth += nesting(tokens[j]); depth != 0 || !tokens[j].MatchIdentifierValue("IS") {
			continue
		}
		next := j + 1
		if next < len(tokens) && tokens[next].MatchIdentifierValue("NOT") {
			next++
		}
		if next+1 < len(tokens) && tokens[next].MatchIdentifierValue("DISTINCT") && tokens[next+1].MatchIdentifierValue("FROM") {
			return true
		}
	}
	return false
}

// comparisonAt finds the operator a value applies last among BETWEEN, which
// binds looser, and the comparisons, which group to the left, so the last of
// them at the top level of tokens: the indexes of its first and last tokens,
// -1 for both where there is none, and whether it is <=>, whose value is
// never NULL. The lexer splits <=, <> and <=> into single characters. IN and
// LIKE group with the comparisons, and are not looked for: measured on 26.3,
// the right operand of IN in a key reads no column, and LIKE refuses the
// UInt8 a comparison returns, so neither changes whose NULL reaches the
// element.
func comparisonAt(tokens []lexer.Token) (start, end int, nullSafe bool) {
	start, end, between := -1, -1, -1
	for j, depth := 0, 0; j < len(tokens); j++ {
		depth += nesting(tokens[j])
		switch {
		case depth != 0:
		case tokens[j].MatchIdentifierValue("BETWEEN"):
			between = j
		case comparisonCharacter(tokens[j]) && (j == 0 || !comparisonCharacter(tokens[j-1])):
			last := j
			for last+1 < len(tokens) && comparisonCharacter(tokens[last+1]) {
				last++
			}
			start, end, nullSafe = j, last, operatorSequence(tokens, j, "<=>")
		}
	}
	if between >= 0 {
		return between, between, false
	}
	return start, end, nullSafe
}

// comparisonCharacter reports whether token is an operator written with the
// characters comparisons are spelled with.
func comparisonCharacter(token lexer.Token) bool {
	return token.Type == lexer.TokenOperator && token.Value != "" && strings.Trim(token.Value, "<>=!") == ""
}

// operatorSequence reports whether the operator tokens that start at
// tokens[i] spell text.
func operatorSequence(tokens []lexer.Token, i int, text string) bool {
	var spelled strings.Builder
	for j := i; j < len(tokens) && spelled.Len() < len(text); j++ {
		if tokens[j].Type != lexer.TokenOperator {
			return false
		}
		spelled.WriteString(tokens[j].Value)
	}
	return spelled.String() == text
}

// splitTop splits tokens at each separator separates reports outside every
// parenthesis, bracket and CASE expression, and leaves the separators out.
func splitTop(tokens []lexer.Token, separates func(lexer.Token) bool) [][]lexer.Token {
	var parts [][]lexer.Token
	depth, start := 0, 0
	for j, token := range tokens {
		depth += nesting(token)
		if depth == 0 && separates(token) {
			parts = append(parts, tokens[start:j])
			start = j + 1
		}
	}
	return append(parts, tokens[start:])
}

// nesting returns 1 for a token that opens a parenthesis, a bracket or a CASE
// expression, -1 for one that closes it, and 0 for any other.
func nesting(token lexer.Token) int {
	switch {
	case token.MatchOperatorValue("(") || token.MatchOperatorValue("[") || token.MatchIdentifierValue("CASE"):
		return 1
	case token.MatchOperatorValue(")") || token.MatchOperatorValue("]") || token.MatchIdentifierValue("END"):
		return -1
	}
	return 0
}

func commaAt(token lexer.Token) bool { return token.MatchOperatorValue(",") }

// tokenText writes tokens back as one text, with a space between two
// identifiers and after a comma, as the server writes a type or an expression.
func tokenText(tokens []lexer.Token) string {
	var text strings.Builder
	for j, token := range tokens {
		if j > 0 && (isIdentifier(tokens[j-1]) && isIdentifier(token) || tokens[j-1].MatchOperatorValue(",")) {
			text.WriteByte(' ')
		}
		text.WriteString(token.Value)
	}
	return text.String()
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

// KeyHoldsNull reports whether a key element of orderBy can hold NULL where
// allow_nullable_key is off: an element that introduces NULL itself
// ([NullSources]), a column of a Nullable type that the key holds as an
// element of its own or reads where its NULL reaches an element, or an element
// whose value holds NULL inside it ([ElementNullSources]). types maps each
// column of the table to its type as the server reports it. PRIMARY KEY is a
// prefix of ORDER BY, so orderBy holds every key element.
func KeyHoldsNull(orderBy string, types map[string]string) bool {
	if len(NullSources(orderBy, "")) != 0 || len(ElementNullSources(orderBy, "", types)) != 0 {
		return true
	}
	// A column the key holds as an element of its own is among those whose
	// NULL reaches an element.
	for column := range NullableReadColumns(orderBy, "", slices.Sorted(maps.Keys(types))) {
		if chtype.AdmitsNull(types[column]) {
			return true
		}
	}
	return false
}

// ElementNullSources returns the values in clause, a key clause of a MergeTree
// table whose SETTINGS clause is settings, that hold NULL although no column
// of a Nullable type holds them: a column whose type holds NULL inside an
// array, a map or a tuple, and a column followed by subscripts in brackets and
// tuple elements written .N or .name, or named by tupleElement or
// arrayElement, where the element taken out holds NULL at any depth
// ([chtype.HoldsNull]). types maps a column to its type, and a column it does
// not name is not read. Each value is spelled as written. A table whose
// settings turn allow_nullable_key on gets none.
//
// Such a value is read wherever its NULL reaches an element, as
// [NullableReadColumns] reads a column: `arr[1] + 1` holds arr[1], and
// `ifNull(arr[1], 0)` holds nothing. An array, a map or a tuple read whole
// reaches it unless a call around it returns no value that holds its NULL
// ([scalarOverValues]).
//
// Measured on 26.3, over arr Array(Nullable(Int32)), t Tuple(a
// Nullable(Int32), b Int32), m Map(String, Nullable(Int32)) and an
// Array(Array(Nullable(Int8))), the server answers `Sorting key contains
// nullable columns` for arr, arr[1], arr[1] + 1, t, t.1, t.1 + 0,
// tupleElement(t, 1), m, m['k'] + 1, an, an[1], arraySort(arr) and
// mapValues(m), and accepts t.2, ifNull(arr[1], 0), isNull(arr[1]),
// length(arr), has(arr, 1) and length(m).
func ElementNullSources(clause, settings string, types map[string]string) []string {
	if AllowsNullableKey(settings) {
		return nil
	}
	reach := nullReach{known: knownColumns(slices.Sorted(maps.Keys(types))), types: types, columns: make(map[string]bool)}
	reach.read(columnTokens(clause, reach.known))
	return reach.elements
}

// accessCall reads element, a call, as arrayElement or tupleElement of a
// column of known, and reports false for any other call.
func accessCall(element []lexer.Token, known map[string]string) (column string, accesses []chtype.Access, ok bool) {
	arguments := listElements(element[2 : len(element)-1])
	if len(arguments) != 2 || len(arguments[0]) != 1 {
		return "", nil, false
	}
	var access chtype.Access
	switch {
	case element[0].MatchIdentifierValue("arrayElement"):
		access.Subscript = true
	case element[0].MatchIdentifierValue("tupleElement") && len(arguments[1]) == 1:
		access = tupleAccess(arguments[1][0])
	default:
		return "", nil, false
	}
	column, ok = known[unquote(arguments[0][0].Value)]
	return column, []chtype.Access{access}, ok && isIdentifier(arguments[0][0])
}

// tupleAccess reads token, the position or the name of a tuple element.
func tupleAccess(token lexer.Token) chtype.Access {
	if position, ok := chtype.Position(token.Value); ok {
		return chtype.Access{Position: position}
	}
	return chtype.Access{Name: unquote(strings.Trim(token.Value, "'"))}
}

// closingBracket returns the position of the bracket that closes the one at
// open, or -1 when none does.
func closingBracket(tokens []lexer.Token, open int) int {
	depth := 0
	for i := open; i < len(tokens); i++ {
		switch {
		case tokens[i].MatchOperatorValue("["):
			depth++
		case tokens[i].MatchOperatorValue("]"):
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// DependsOnServerNullableKey reports whether a MergeTree table whose SETTINGS
// clause is settings and whose sorting key is orderBy needs allow_nullable_key
// and takes it from the server's merge_tree default: settings names no
// allow_nullable_key, and the key holds an element that can be NULL
// ([KeyHoldsNull]). types maps each column to its type.
//
// Measured on 26.3 with `<merge_tree><allow_nullable_key>1</allow_nullable_key>`
// in the server configuration, a table created with a Nullable key element
// and no SETTINGS entry for it lists no allow_nullable_key in
// system.tables.engine_full, while the same CREATE TABLE fails on a server
// without the default. Stating the setting makes the dependency part of the
// table's description, so a description read from such a server creates the
// table on any server, and a declaration that states it compares unchanged
// ([WithNullableKey]).
func DependsOnServerNullableKey(settings, orderBy string, types map[string]string) bool {
	_, stated := nullableKeySetting(settings)
	return !stated && KeyHoldsNull(orderBy, types)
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
