package viewcolumns

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// listToken is one token of a body other than white space and comments, and
// how many parentheses and brackets it is inside. An opening one and the one
// that closes it count as outside themselves.
type listToken struct {
	lexer.Token
	depth int
	// doubleQuotedString says that the dialect reads "x" as a string.
	doubleQuotedString bool
}

// word reports a token written without quotes: a keyword, a name or a number.
func (t listToken) word() bool {
	return t.Type == lexer.TokenIdentifier && !t.quoted()
}

// quoted reports a string or a quoted name.
func (t listToken) quoted() bool {
	return t.Type == lexer.TokenString || t.Type == lexer.TokenIdentifier && t.Value != "" && strings.ContainsAny(t.Value[:1], "\"`[")
}

// literal reports a string. The lexer gives a name in double quotes the same
// type, and the dialect says which one it is.
func (t listToken) literal() bool {
	return t.Type == lexer.TokenString && (t.doubleQuotedString || !strings.HasPrefix(t.Value, `"`))
}

// number reports a token that starts a number.
func (t listToken) number() bool {
	return t.word() && t.Value[0] >= '0' && t.Value[0] <= '9'
}

// is reports the keyword word, in any letter case.
func (t listToken) is(word string) bool {
	return t.word() && strings.EqualFold(t.Value, word)
}

// names reports a token that can be an alias: a name, quoted or not.
func (t listToken) names() bool {
	return !t.literal() && isAliasIdentifier(t.Value)
}

// unit reports a word that is a unit of time, in the singular or the plural.
func (t listToken) unit() bool {
	word := strings.ToUpper(t.Value)
	return t.word() && (unitWords[word] || unitWords[strings.TrimSuffix(word, "S")] || strings.HasPrefix(word, "SQL_TSI_"))
}

// separates reports the comma between two items.
func (t listToken) separates() bool {
	return t.depth == 0 && t.Type == lexer.TokenOperator && t.Value == ","
}

// startsClause reports a token that starts what follows a select list, where
// no operand is due.
func (t listToken) startsClause() bool {
	return t.depth == 0 && (t.Type == lexer.TokenSemicolon || t.word() && clauseWords[strings.ToUpper(t.Value)])
}

// endsOperand reports whether an expression can end at the token. An operator
// is never an operand, whether it is written in symbols or as a word.
func (t listToken) endsOperand() bool {
	if t.quoted() || t.Value == ")" || t.Value == "]" {
		return true
	}
	word := strings.ToUpper(t.Value)
	return t.word() && !infixWords[word] && !prefixWords[word] && !openingWords[word]
}

func wordSet(words string) map[string]bool {
	set := make(map[string]bool)
	for word := range strings.FieldsSeq(words) {
		set[word] = true
	}
	return set
}

// clauseWords are the words that end a select list at its top level.
var clauseWords = wordSet("EXCEPT FETCH FOR FROM GROUP HAVING INTERSECT INTO LIMIT MINUS OFFSET ORDER UNION WHERE WINDOW")

// quantifierWords are the words between a comparison and the subquery it reads.
var quantifierWords = wordSet("ALL ANY SOME")

// clauseNames are the clause words that a server also takes as the name of a
// column.
var clauseNames = wordSet("FETCH LIMIT MINUS OFFSET WINDOW")

// inExpression are the clause words that are a part of an expression behind
// another word, as in `a IS DISTINCT FROM b` and `f(x) WITHIN GROUP (...)`.
var inExpression = phrases("COLLATION FOR", "DISTINCT FROM", "MULTISET EXCEPT", "MULTISET INTERSECT", "MULTISET UNION", "VALUE FOR", "WITHIN GROUP")

// selectItem is one item of a select list: its tokens, and the text it is
// written in, comments and white space included.
type selectItem struct {
	body       string
	start, end int
	tokens     []listToken
	commented  bool
	// transactSQL says that the item is T-SQL, where a string is an alias too.
	transactSQL bool
}

// text is what the body holds from the first of tokens to the last.
func (i selectItem) text(tokens []listToken) string {
	return i.body[tokens[0].Start:tokens[len(tokens)-1].End]
}

// withoutLeadingAlias is the item without the alias T-SQL takes before the
// expression, `total = a + b`. T-SQL has no comparison in a select list, so an
// equals sign behind the first name is always that one. A name after AS beside it
// would be a second alias, which the server refuses. `a = ANY (...)` can only be
// a comparison and stays whole.
func (i selectItem) withoutLeadingAlias() selectItem {
	if len(i.tokens) < 3 || !i.tokens[0].names() && !i.tokens[0].literal() || i.tokens[1].Value != "=" ||
		quantifierWords[strings.ToUpper(i.tokens[2].Value)] {
		return i
	}
	i.start, i.tokens = i.tokens[1].End, i.tokens[2:]
	return i
}

// selectList is the items of a body's first select list, and where in the body
// the list starts and ends.
type selectList struct {
	start, end int
	items      []selectItem
}

type queryParts struct{ prefix, body, suffix string }

// cutQuery leaves any enclosing parentheses and WITH clause outside the
// query to rewrite. Only the first branch of a set operation names columns.
// A SELECT in a later branch cannot supply aliases for the first one.
func cutQuery(body, dialect string) (queryParts, error) {
	tokens, _, err := significantTokens(body, dialect)
	if err != nil {
		return queryParts{}, err
	}

	// A parenthesis around each branch is not a wrapper around the query.
	depth := 0
	for depth < len(tokens)/2 && tokens[depth].MatchOperatorValue("(") && tokens[len(tokens)-1-depth].MatchOperatorValue(")") {
		depth++
	}
	if depth > 0 {
		for _, token := range tokens[depth : len(tokens)-depth] {
			depth = min(depth, token.depth)
		}
	}
	start, end := 0, len(body)
	if depth > 0 {
		start = tokens[depth-1].End
		end = tokens[len(tokens)-depth].Start
		tokens = tokens[depth : len(tokens)-depth]
		for i := range tokens {
			tokens[i].depth -= depth
		}
	}
	if len(tokens) > 0 && tokens[0].is("WITH") {
		at := slices.IndexFunc(tokens, func(token listToken) bool { return token.depth == 0 && (token.is("SELECT") || token.is("VALUES")) })
		if at >= 0 && endsWithClause(tokens[:at]) {
			start = tokens[at].Start
		}
	}
	return queryParts{prefix: body[:start], body: body[start:end], suffix: body[end:]}, nil
}

// endsWithClause reports whether tokens, which start with WITH, end with it: in
// the parentheses of its last common table expression, or in the SEARCH or CYCLE
// clause PostgreSQL takes behind them.
func endsWithClause(tokens []listToken) bool {
	last := len(tokens) - 1
	for last >= 0 && (tokens[last].depth > 0 || tokens[last].Value != ")") {
		last--
	}
	behind := tokens[last+1:]
	return last >= 0 && (len(behind) == 0 || behind[0].is("SEARCH") || behind[0].is("CYCLE"))
}

// readSelectList reads the select list of body, which starts with SELECT.
func readSelectList(body, dialect string) (selectList, error) {
	tokens, comments, err := significantTokens(body, dialect)
	if err != nil {
		return selectList{}, err
	}
	described, _ := platform.Lookup(dialect)
	transactSQL := described.Grammar.Routines.Body == descriptor.RoutineTransactSQL
	if len(tokens) > 0 && tokens[0].is("VALUES") {
		return selectList{}, fmt.Errorf("%w: column aliases on VALUES are unsupported", ErrUnreadableSelectList)
	}
	if len(tokens) == 0 || !tokens[0].is("SELECT") {
		return selectList{}, fmt.Errorf("%w: no SELECT keyword", ErrUnreadableSelectList)
	}
	first := afterQuantifier(tokens)
	list := selectList{start: tokens[first-1].End, end: len(body)}
	for start, textStart := first, list.start; ; {
		at, err := itemEnd(body, tokens, start)
		if err != nil {
			return selectList{}, err
		}
		item := selectItem{body: body, start: textStart, end: len(body), tokens: tokens[start:at], transactSQL: transactSQL}
		if transactSQL {
			item = item.withoutLeadingAlias()
		}
		if at < len(tokens) {
			item.end = tokens[at].Start
		}
		item.commented = slices.ContainsFunc(comments, func(comment lexer.Token) bool { return comment.Start >= item.start && comment.Start < item.end })
		list.items = append(list.items, item)
		if at == len(tokens) || !tokens[at].separates() {
			list.end = item.end
			return list, nil
		}
		start, textStart = at+1, tokens[at].End
	}
}

// itemEnd is the index of the token after the item that starts at start: a
// comma, what follows the list, or the end of tokens.
//
// A word that starts a clause can also be a name, such as MySQL's column
// offset, and only the expression says which one it is: in
// `CASE WHEN offset > 5 THEN 1 END` an operand is due, and in `1 OFFSET 5` none
// is. So the expression reader says where the item ends. Behind an expression
// it does not know, only the words that are a name nowhere end the item, and
// one that can be either is refused.
func itemEnd(body string, tokens []listToken, start int) (int, error) {
	reader := expressionReader{body: body, tokens: tokens[start:]}
	if reader.expression() {
		at := start + reader.at
		switch {
		case at+1 < len(tokens) && tokens[at].is("AS"):
			at += 2
		case at < len(tokens) && isBareAlias(tokens, at):
			at++
		}
		if at == len(tokens) || tokens[at].separates() || tokens[at].startsClause() {
			return at, nil
		}
	}
	for at := start; at < len(tokens); at++ {
		token := tokens[at]
		switch {
		case token.separates():
			return at, nil
		case !token.startsClause() || at > start && !endsUnknown(tokens, at):
			continue
		case token.word() && clauseNames[strings.ToUpper(token.Value)]:
			if at == start || isBareAlias(tokens, at) {
				continue
			}
			return 0, fmt.Errorf("%w: cannot tell whether %s in %q is a name or starts a clause; put the expression in parentheses",
				ErrUnreadableSelectList, token.Value, body[tokens[start].Start:token.End])
		}
		return at, nil
	}
	return len(tokens), nil
}

// endsUnknown reports whether the clause word at, behind an item the expression
// reader does not know, ends it: the token before it can end an expression.
// FROM is a name on no server, so it ends the item behind an operator too, such
// as one that names a column.
func endsUnknown(tokens []listToken, at int) bool {
	token, previous := tokens[at], tokens[at-1]
	if previous.Value == "." || slices.ContainsFunc(inExpression, func(words []string) bool { return previous.is(words[0]) && token.is(words[1]) }) {
		return false
	}
	return token.is("FROM") || token.Type == lexer.TokenSemicolon || previous.endsOperand()
}

// isBareAlias reports whether the token at, behind a complete expression, is an
// alias rather than the start of a clause. A word that can be either is an
// alias where nothing follows that a clause could hold.
func isBareAlias(tokens []listToken, at int) bool {
	token := tokens[at]
	if !token.names() || token.startsClause() && !clauseNames[strings.ToUpper(token.Value)] {
		return false
	}
	return at+1 == len(tokens) || tokens[at+1].separates() || tokens[at+1].startsClause()
}

// significantTokens is the tokens of body with their nesting, and its comments
// apart. A body whose parentheses do not pair is refused.
func significantTokens(body, dialect string) (tokens []listToken, comments []lexer.Token, err error) {
	scanner := lexer.NewLexerWithOptions(body, dialectlexer.Options(dialect))
	described, _ := platform.Lookup(dialect)
	depth := 0
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		switch token.Type {
		case lexer.TokenWhitespace:
			continue
		case lexer.TokenComment:
			comments = append(comments, token)
			continue
		}
		operator := token.Type == lexer.TokenOperator
		if operator && (token.Value == ")" || token.Value == "]") {
			depth--
		}
		if depth < 0 {
			return nil, nil, fmt.Errorf("%w: a parenthesis closes nothing", ErrUnreadableSelectList)
		}
		tokens = append(tokens, listToken{Token: token, depth: depth, doubleQuotedString: described.Comparison.DoubleQuotedStrings})
		if operator && (token.Value == "(" || token.Value == "[") {
			depth++
		}
	}
	if depth != 0 {
		return nil, nil, fmt.Errorf("%w: a parenthesis is not closed", ErrUnreadableSelectList)
	}
	return tokens, comments, nil
}

// afterQuantifier is the index of the first token of the list, past a DISTINCT
// or ALL that follows SELECT, the expressions of a DISTINCT ON, and SQL
// Server's TOP.
func afterQuantifier(tokens []listToken) int {
	at := 1
	is := func(word string) bool { return at < len(tokens) && tokens[at].is(word) }
	// group skips one token, or a parenthesized group.
	group := func() {
		at++
		for at < len(tokens) && tokens[at].depth > 0 {
			at++
		}
		if at < len(tokens) && tokens[at].Value == ")" {
			at++
		}
	}
	switch {
	case is("DISTINCT"):
		at++
		if is("ON") {
			at++
			group()
		}
	case is("ALL"), startsWithUnique(tokens[at:]):
		at++
	}
	// TOP is a name on every other engine, and never one before a number.
	if is("TOP") && at+1 < len(tokens) && (tokens[at+1].Value == "(" || tokens[at+1].word() && tokens[at+1].Value[0] >= '0' && tokens[at+1].Value[0] <= '9') {
		at++
		group()
		if is("PERCENT") {
			at++
		}
		if is("WITH") && at+1 < len(tokens) && tokens[at+1].is("TIES") {
			at += 2
		}
	}
	return min(at, len(tokens))
}
