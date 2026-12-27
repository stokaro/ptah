// Package indexkey reads the key list of a CREATE INDEX: what each key
// indexes, and the clauses after it.
//
// PostgreSQL's grammar of one key is
//
//	{ column | ( expression ) | call(...) } [ COLLATE collation ]
//	    [ opclass [ ( param = value [, ...] ) ] ] [ ASC | DESC ] [ NULLS { FIRST | LAST } ]
//
// and YugabyteDB also takes HASH where a direction stands, after one key or
// after several in parentheses. A schema file holds that text, and
// pg_get_indexdef prints it, so one reader answers for both: read by two, a
// clause one of them knows and the other keeps as text is a difference that
// never goes away, and the index is built again on every apply.
//
// A clause this package reads belongs in every place that carries a key: the
// reader of the catalog, the comparison and the renderer.
package indexkey

import (
	"cmp"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/pgcollation"
	"ptah.run/internal/pgname"
	"ptah.run/internal/sqlident"
)

// Key is one key of an index.
type Key struct {
	// Column is the column as written, its quotes included, and empty for an
	// expression.
	Column string
	// Expr is the text of an expression, without the parentheses around it.
	Expr string
	// Collation is the collation the key names, in the spelling
	// [pgcollation.Name.Model] writes, and empty where it names none.
	Collation string
	// Operator is the operator class the key names, with its schema and its
	// parameters where it names them.
	Operator string
	// Sharding is [schemamodel.IndexShardingHash] or
	// [schemamodel.IndexShardingRange] where the key states one, on a dialect
	// that has both.
	Sharding string
	Desc     bool
	// NullsOrder is [schemamodel.NullsOrderFirst], [schemamodel.NullsOrderLast]
	// or empty.
	NullsOrder string
}

// grammars holds the index grammar of every dialect.
var grammars = descriptortable.New(func(described descriptor.Dialect) descriptor.IndexGrammar {
	return described.Grammar.Indexes
})

// Read reads element, one element of a key list as dialect writes it. The
// element is one key, or on a dialect with hash keys several that share a
// HASH, `(a, b) HASH`. suffixed reports that the element states something
// besides what it indexes. ok is false for an element this package does not
// understand whole, and a caller then keeps its text.
func Read(element, dialect string) (keys []Key, suffixed, ok bool) {
	written := syntax{dialect: dialect, grammar: grammars.Get(dialect)}
	tokens := significantTokens(element, dialect)
	if len(tokens) == 0 {
		return nil, false, false
	}
	// A COLLATE on a dialect that takes none as a clause of the key, anywhere
	// in the element, keeps the element's text, where a reader can still see
	// the clause.
	if !written.grammar.KeyClauses && !written.grammar.BareExpressions &&
		slices.ContainsFunc(tokens, func(token lexer.Token) bool { return token.MatchIdentifierValue("COLLATE") }) {
		return nil, false, false
	}
	key, head, read := written.trailingClauses(tokens)
	if !read {
		return nil, false, false
	}
	suffixed = len(head) < len(tokens)

	switch {
	case collationAt(head) >= 0 && !written.grammar.BareExpressions:
		// A second COLLATE. Where a key is any expression, it is a part of one.
		return nil, false, false
	case len(head) == 1 && isNameToken(head[0]) && !written.constant(head[0]):
		key.Column = head[0].Value
	case key.Sharding == schemamodel.IndexShardingHash && isNameList(head):
		for _, name := range head[1 : len(head)-1] {
			if isNameToken(name) {
				shared := key
				shared.Column = name.Value
				keys = append(keys, shared)
			}
		}
		return keys, suffixed, true
	case isBalancedGroup(head):
		key.Expr = strings.TrimSpace(element[head[0].End:head[len(head)-1].Start])
		if inner, ok := written.insideParentheses(element, head); ok {
			key.Column, key.Expr, key.Collation = inner.Column, inner.Expr, cmp.Or(key.Collation, inner.Collation)
			suffixed = true
		}
	case written.expression(head):
		key.Expr = textOf(element, head)
	default:
		return nil, false, false
	}
	return []Key{key}, suffixed, key.Column != "" || key.Expr != ""
}

// syntax is how a dialect writes a key.
type syntax struct {
	dialect string
	grammar descriptor.IndexGrammar
}

// columnInParentheses is the column group holds in one pair of parentheses or
// more and nothing beside it.
func columnInParentheses(group []lexer.Token) (name string, ok bool) {
	for isBalancedGroup(group) {
		group = group[1 : len(group)-1]
	}
	if len(group) != 1 {
		return "", false
	}
	return columnReference(group)
}

// insideParentheses reads what group, a key in parentheses, indexes, where the
// server stores another key than an expression of that text. PostgreSQL takes a
// COLLATE that applies to the whole of the expression out of it, as the
// collation of the key, unless the key names another one after the
// parentheses, and `(a)` is the column a. Oracle too stores `(a)` as the
// column. ok is false where neither holds, and the key is then the expression as
// written.
func (s syntax) insideParentheses(element string, group []lexer.Token) (key Key, ok bool) {
	if s.grammar.BareExpressions {
		name, named := columnInParentheses(group)
		return Key{Column: name}, named
	}
	if !s.grammar.KeyClauses {
		return Key{}, false
	}
	inside := group
	for {
		for isBalancedGroup(inside) {
			inside = inside[1 : len(inside)-1]
		}
		at := collationAt(inside)
		if at < 0 || !pgname.SingleOperand(textOf(element, inside[:at])) {
			break
		}
		collation, _, read := trailingCollation(inside)
		if !read {
			break
		}
		key.Collation = cmp.Or(key.Collation, collation)
		inside = inside[:at]
	}
	if column, named := columnReference(inside); named {
		key.Column = column
		return key, true
	}
	key.Expr = textOf(element, inside)
	return key, key.Collation != ""
}

// constantWords are the words that stand for a value where a column can stand.
// PostgreSQL reserves them, so a column of the name is written in quotes. An
// index over the constant true holds a table to one row.
var constantWords = []string{"true", "false", "null"}

// columnReference reads tokens as a column, which may stand after its table and
// the schema of that, and returns the name as written.
func columnReference(tokens []lexer.Token) (string, bool) {
	if len(tokens)%2 == 0 || len(tokens) > 5 {
		return "", false
	}
	for position, token := range tokens {
		// The lexer reads a number as a word.
		named := isNameToken(token) && (token.Value[0] < '0' || token.Value[0] > '9')
		if position%2 == 0 && !named || position%2 == 1 && !token.MatchOperatorValue(".") {
			return "", false
		}
	}
	column := tokens[len(tokens)-1]
	if len(tokens) == 1 && slices.ContainsFunc(constantWords, column.MatchIdentifierValue) {
		return "", false
	}
	return column.Value, true
}

// textOf is the part of element that tokens, a run of its tokens, span.
func textOf(element string, tokens []lexer.Token) string {
	if len(tokens) == 0 {
		return ""
	}
	return element[tokens[0].Start:tokens[len(tokens)-1].End]
}

// trailingClauses reads the clauses of a key, from the last one to the first,
// and returns the tokens before them, which are what the key indexes. read is
// false where a COLLATE does not read as one.
func (s syntax) trailingClauses(tokens []lexer.Token) (key Key, head []lexer.Token, read bool) {
	end := len(tokens)
	if order, consumed := trailingNullsOrder(tokens[:end]); consumed > 0 {
		key.NullsOrder = order
		end -= consumed
	}
	if direction, consumed := trailingSortDirection(tokens[:end]); consumed > 0 {
		key.Desc = direction
		if s.grammar.KeySharding {
			key.Sharding = schemamodel.IndexShardingRange
		}
		end -= consumed
	} else if s.grammar.KeySharding && end > 1 && tokens[end-1].MatchIdentifierValue("HASH") {
		key.Sharding = schemamodel.IndexShardingHash
		end--
	}
	if class, consumed := s.trailingOperatorClass(tokens[:end]); consumed > 0 {
		key.Operator = class
		end -= consumed
	}
	if s.grammar.KeyClauses {
		collation, consumed, read := trailingCollation(tokens[:end])
		if !read {
			return Key{}, nil, false
		}
		key.Collation = collation
		end -= consumed
	}
	return key, tokens[:end], true
}

// significantTokens lexes text as dialect reads it, without white space and
// comments. Offsets are relative to text.
func significantTokens(text, dialect string) []lexer.Token {
	scanner := lexer.NewLexerWithOptions(text, dialectlexer.Options(dialect))
	var tokens []lexer.Token
	for {
		token := scanner.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
		default:
			tokens = append(tokens, token)
		}
	}
}

// isNameToken reports whether a token can be a column name in a key list. The
// lexer hands a double-quoted identifier back as a string token, so a key list
// written by Ptah's PostgreSQL renderer, which quotes every column, is made of
// string tokens rather than identifier tokens.
func isNameToken(token lexer.Token) bool {
	return token.Type == lexer.TokenIdentifier || isDoubleQuotedIdentifier(token)
}

// expression reports tokens the dialect takes as a key without parentheses.
func (s syntax) expression(tokens []lexer.Token) bool {
	return (s.grammar.KeyClauses || s.grammar.KeyCalls) && isCall(tokens) || s.grammar.BareExpressions && len(tokens) > 0
}

// constant reports a number or NULL without quotes, which the lexer gives the
// type of a name, on a dialect whose keys take one. Beside a column it makes an
// index hold the rows where the column is NULL, as `(b DESC, 0)` does on Oracle.
func (s syntax) constant(token lexer.Token) bool {
	return s.grammar.BareExpressions &&
		(token.MatchIdentifierValue("NULL") || token.Type == lexer.TokenIdentifier && token.Value[0] >= '0' && token.Value[0] <= '9')
}

// isDoubleQuotedIdentifier reports the PostgreSQL-family quoting of a name. A
// backtick or bracket spelling is MySQL's or SQL Server's, and neither dialect
// has operator classes; see trailingOperatorClass.
func isDoubleQuotedIdentifier(token lexer.Token) bool {
	return token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`)
}

// isNameList reports whether the tokens are column names in parentheses,
// separated by commas.
func isNameList(tokens []lexer.Token) bool {
	if !isBalancedGroup(tokens) || len(tokens)%2 == 0 {
		return false
	}
	for position, token := range tokens[1 : len(tokens)-1] {
		if position%2 == 0 && !isNameToken(token) || position%2 == 1 && !token.MatchOperatorValue(",") {
			return false
		}
	}
	return true
}

// isCall reports whether the tokens are one function call, `lower(name)` or
// `app.fold(name)`, which PostgreSQL takes as a key without parentheses of its
// own.
func isCall(tokens []lexer.Token) bool {
	last := len(tokens) - 1
	if last < 2 || !tokens[last].MatchOperatorValue(")") {
		return false
	}
	open := matchingOpenParen(tokens, last)
	if open%2 == 0 {
		return false
	}
	for position, token := range tokens[:open] {
		if position%2 == 0 && !isNameToken(token) || position%2 == 1 && !token.MatchOperatorValue(".") {
			return false
		}
	}
	return true
}

// collationAt is the position of the last COLLATE in tokens outside
// parentheses, where it is a clause of the key and no part of an expression,
// or -1.
func collationAt(tokens []lexer.Token) int {
	at, depth := -1, 0
	for position, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth == 0 && position > 0 && token.MatchIdentifierValue("COLLATE"):
			at = position
		}
	}
	return at
}

// trailingCollation reads a COLLATE clause off the end of a key, and reports
// how many tokens it spans. read is false where a COLLATE stands without one
// name after it, which leaves the element to a reader that can refuse it.
func trailingCollation(tokens []lexer.Token) (collation string, consumed int, read bool) {
	at := collationAt(tokens)
	if at < 0 {
		return "", 0, true
	}
	parts, ok := nameParts(tokens[at+1:])
	if !ok {
		return "", 0, false
	}
	name, err := pgcollation.FromWritten(parts...)
	if err != nil {
		return "", 0, false
	}
	return name.Model(), len(tokens) - at, true
}

// nameParts reads tokens as one name of one or two parts, `"C"` or
// `pg_catalog."C"`, as written.
func nameParts(tokens []lexer.Token) ([]string, bool) {
	switch {
	case len(tokens) == 1 && isNameToken(tokens[0]):
		return []string{tokens[0].Value}, true
	case len(tokens) == 3 && isNameToken(tokens[0]) && tokens[1].MatchOperatorValue(".") && isNameToken(tokens[2]):
		return []string{tokens[0].Value, tokens[2].Value}, true
	default:
		return nil, false
	}
}

// trailingNullsOrder reads a NULLS FIRST or NULLS LAST suffix and reports how
// many tokens it spans.
func trailingNullsOrder(tokens []lexer.Token) (string, int) {
	if len(tokens) < 3 || !tokens[len(tokens)-2].MatchIdentifierValue("NULLS") {
		return "", 0
	}
	switch {
	case tokens[len(tokens)-1].MatchIdentifierValue("FIRST"):
		return schemamodel.NullsOrderFirst, 2
	case tokens[len(tokens)-1].MatchIdentifierValue("LAST"):
		return schemamodel.NullsOrderLast, 2
	default:
		return "", 0
	}
}

// trailingSortDirection reads an ASC or DESC suffix. ASC is consumed and
// reported as "not descending" rather than left in the text: PostgreSQL's own
// catalog reports an ascending key by saying nothing. On a dialect with hash
// keys the caller also records that the key states a direction.
func trailingSortDirection(tokens []lexer.Token) (desc bool, consumed int) {
	if len(tokens) < 2 {
		return false, 0
	}
	switch {
	case tokens[len(tokens)-1].MatchIdentifierValue("DESC"):
		return true, 1
	case tokens[len(tokens)-1].MatchIdentifierValue("ASC"):
		return false, 1
	default:
		return false, 0
	}
}

// trailingOperatorClass reads an operator class, with or without a parameter
// list, off the end of a key element. A dialect with [descriptor.IndexGrammar]
// KeyClauses may name the schema of the class.
//
// This reader is dialect-neutral, so the discrimination is by spelling
// rather than by a dialect name: the key the class follows has to be spelled
// the PostgreSQL-family way, bare or double-quoted. An operator class exists
// only in that family, a backtick- or bracket-quoted key belongs to a dialect
// that has none, and MySQL's `name(10)` prefix length is not a class because
// its head is neither one identifier nor a parenthesized group.
//
// The parameter list is re-spelled `name(a=1, b=2)` rather than copied out of
// the input, because that is exactly how the live-database reader spells the
// same class -- `pg_opclass.opcname` joined to `pg_attribute.attoptions` with
// ", " -- and the two spellings are compared to each other. Copying the input
// would make `tsvector_ops (siglen = 64)` differ from the catalog's
// `tsvector_ops(siglen=64)` and rebuild the index forever.
func (s syntax) trailingOperatorClass(tokens []lexer.Token) (string, int) {
	if len(tokens) < 2 || !isPostgresKeySpelling(tokens[0]) {
		return "", 0
	}
	// The last word of a longer key is an operand there, as b is in `a || b`, and
	// the letters behind a number are a part of it, as in 1e3.
	if s.grammar.BareExpressions && (len(tokens) > 2 || s.constant(tokens[0])) {
		return "", 0
	}
	last := len(tokens) - 1
	if name, length := s.className(tokens); length > 0 {
		return name, length
	}
	if !tokens[last].MatchOperatorValue(")") {
		return "", 0
	}
	open := matchingOpenParen(tokens, last)
	// open == 1 would make the whole element a function call -- `lower(name)`
	// -- which is the key itself and not a class applied to one.
	if open < 2 {
		return "", 0
	}
	name, length := s.className(tokens[:open])
	if length == 0 {
		return "", 0
	}
	params, ok := operatorClassParams(tokens[open+1 : last])
	if !ok {
		return "", 0
	}
	return name + "(" + params + ")", len(tokens) - open + length
}

// className reads the name of an operator class off the end of tokens, which
// hold at least one token of the key before it, and reports how many tokens
// it spans. A name with a schema is written the way PostgreSQL prints one:
// each part in double quotes only where it needs them.
func (s syntax) className(tokens []lexer.Token) (string, int) {
	last := len(tokens) - 1
	if last < 1 {
		return "", 0
	}
	if s.grammar.KeyClauses && last >= 3 && tokens[last-1].MatchOperatorValue(".") && isNameToken(tokens[last-2]) && isNameToken(tokens[last]) &&
		!followsCollate(tokens, last-2) {
		return s.catalogSpelling(tokens[last-2]) + "." + s.catalogSpelling(tokens[last]), 3
	}
	if tokens[last-1].MatchOperatorValue(".") || followsCollate(tokens, last) {
		return "", 0
	}
	if tokens[last].Type == lexer.TokenIdentifier {
		return tokens[last].Value, 1
	}
	if s.grammar.KeyClauses && isDoubleQuotedIdentifier(tokens[last]) {
		return s.catalogSpelling(tokens[last]), 1
	}
	return "", 0
}

// followsCollate reports whether the name at position is the word COLLATE or
// the collation after one, rather than an operator class.
func followsCollate(tokens []lexer.Token, position int) bool {
	return position > 0 && (tokens[position].MatchIdentifierValue("COLLATE") || tokens[position-1].MatchIdentifierValue("COLLATE"))
}

// catalogSpelling writes a name token as the server prints the name: folded and
// bare where that spells it, and in double quotes otherwise.
func (s syntax) catalogSpelling(token lexer.Token) string {
	if !isDoubleQuotedIdentifier(token) {
		return strings.ToLower(token.Value)
	}
	name := sqlident.UnquoteDoubleQuoted(token.Value)
	if name != strings.ToLower(name) {
		return sqlident.Quote(s.dialect, name)
	}
	return sqlident.BareOrQuoted(s.dialect, name)
}

// isPostgresKeySpelling reports whether an element begins the way a
// PostgreSQL-family key does: a bare identifier, a double-quoted one, or an
// opening parenthesis for an expression.
//
// A backtick or a bracket is MySQL's or SQL Server's quoting, and this lexer
// hands `name` back as one identifier token, so the quote character has to be
// looked at rather than the token kind.
func isPostgresKeySpelling(token lexer.Token) bool {
	if strings.HasPrefix(token.Value, "`") || strings.HasPrefix(token.Value, "[") {
		return false
	}
	return isNameToken(token) || token.MatchOperatorValue("(")
}

// operatorClassParams re-spells the inside of an operator class parameter list
// as the catalog reports it. It refuses anything that is not a comma-separated
// list of `name = value`, because a shape it cannot re-spell is a shape it
// cannot compare.
func operatorClassParams(tokens []lexer.Token) (string, bool) {
	if len(tokens) == 0 {
		return "", false
	}
	entries := make([]string, 0, (len(tokens)+3)/4)
	for position := 0; position < len(tokens); position += 4 {
		if position+2 >= len(tokens) {
			return "", false
		}
		name := tokens[position]
		if name.Type != lexer.TokenIdentifier || !tokens[position+1].MatchOperatorValue("=") {
			return "", false
		}
		value := tokens[position+2]
		if value.Type == lexer.TokenOperator {
			return "", false
		}
		entries = append(entries, name.Value+"="+unquoteIndexOptionValue(value.Value))
		if position+3 < len(tokens) && !tokens[position+3].MatchOperatorValue(",") {
			return "", false
		}
	}
	return strings.Join(entries, ", "), true
}

// unquoteIndexOptionValue strips the quoting PostgreSQL puts around an index
// option value. `siglen='64'` and `siglen=64` are the same parameter, and
// `pg_attribute.attoptions` reports the unquoted one; recording the quotes
// would rebuild the index for the difference between two spellings of a number.
func unquoteIndexOptionValue(value string) string {
	if unquoted, err := strconv.Unquote(value); err == nil {
		return unquoted
	}
	if len(value) >= 2 && strings.HasPrefix(value, "'") && strings.HasSuffix(value, "'") {
		value = strings.TrimSuffix(strings.TrimPrefix(value, "'"), "'")
		return strings.ReplaceAll(value, "''", "'")
	}
	return value
}

// isBalancedGroup reports whether the tokens are one parenthesized group and
// nothing else, so that `(lower(name))` is a group and `(a) || (b)` is not.
func isBalancedGroup(tokens []lexer.Token) bool {
	if len(tokens) < 3 || !tokens[0].MatchOperatorValue("(") || !tokens[len(tokens)-1].MatchOperatorValue(")") {
		return false
	}
	return matchingOpenParen(tokens, len(tokens)-1) == 0
}

// matchingOpenParen reports the index of the "(" that the ")" at closeIndex
// closes, or -1 when the tokens are unbalanced.
func matchingOpenParen(tokens []lexer.Token, closeIndex int) int {
	depth := 0
	for position := closeIndex; position >= 0; position-- {
		switch {
		case tokens[position].MatchOperatorValue(")"):
			depth++
		case tokens[position].MatchOperatorValue("("):
			depth--
			if depth == 0 {
				return position
			}
		}
	}
	return -1
}
