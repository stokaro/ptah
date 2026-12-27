package viewcolumns

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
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

func wordSet(words string) map[string]bool {
	set := make(map[string]bool)
	for word := range strings.FieldsSeq(words) {
		set[word] = true
	}
	return set
}

// clauseWords are the words that end a select list at its top level.
var clauseWords = wordSet("EXCEPT FETCH FOR FROM GROUP HAVING INTERSECT INTO LIMIT MINUS OFFSET ORDER UNION WHERE WINDOW")

// setOperators are the clause words that join another query.
var setOperators = wordSet("EXCEPT INTERSECT MINUS UNION")

// queryStarts are the words that can follow a set operator.
var queryStarts = wordSet("ALL DISTINCT FROM SELECT TABLE VALUES WITH")

// selectItem is one item of a select list: its tokens, and the text it is
// written in, comments and white space included.
type selectItem struct {
	body       string
	start, end int
	tokens     []listToken
	commented  bool
}

// text is what the body holds from the first of tokens to the last.
func (i selectItem) text(tokens []listToken) string {
	return i.body[tokens[0].Start:tokens[len(tokens)-1].End]
}

// selectList is the items of a body's first select list, and where in the body
// the list starts and ends.
type selectList struct {
	start, end int
	items      []selectItem
}

// readSelectList reads the select list of body, which starts with SELECT.
//
// The list ends at the first word outside every parenthesis that starts another
// clause or the next branch of a set operation, or at the end of the body.
func readSelectList(body, dialect string) (selectList, error) {
	tokens, comments, err := significantTokens(body, dialect)
	if err != nil {
		return selectList{}, err
	}
	if len(tokens) == 0 || !tokens[0].is("SELECT") {
		return selectList{}, fmt.Errorf("%w: no SELECT keyword", ErrUnreadableSelectList)
	}
	first := afterQuantifier(tokens)
	list := selectList{start: tokens[first-1].End, end: len(body)}
	item := selectItem{body: body, start: list.start}
	add := func(end int) {
		item.end = end
		item.commented = slices.ContainsFunc(comments, func(comment lexer.Token) bool { return comment.Start >= item.start && comment.Start < end })
		list.items = append(list.items, item)
	}
	for at := first; at < len(tokens); at++ {
		token := tokens[at]
		switch {
		case token.depth == 0 && token.Value == ",":
			add(token.Start)
			item = selectItem{body: body, start: token.End}
			continue
		case token.depth == 0 && endsList(tokens, first, at):
			list.end = token.Start
			add(token.Start)
			return list, nil
		}
		item.tokens = append(item.tokens, token)
	}
	add(len(body))
	return list, nil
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
	case is("ALL"):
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

// endsList reports whether the token at, outside every parenthesis, is not part
// of the select list, which starts at first, but the start of what follows it.
//
// A word that starts a clause is also a name on some server, such as MySQL's
// column offset. So it starts one only after an operand and before something
// that a clause holds. FROM is a name on none.
func endsList(tokens []listToken, first, at int) bool {
	token, previous := tokens[at], tokens[at-1]
	if token.Type == lexer.TokenSemicolon {
		return true
	}
	if !token.word() || !clauseWords[strings.ToUpper(token.Value)] || previous.Value == "." {
		return false
	}
	if token.is("FROM") {
		// `a IS DISTINCT FROM b` compares; the list goes on.
		return at == first || !previous.is("DISTINCT")
	}
	if at == first || at+1 == len(tokens) || !previous.word() && !previous.quoted() && previous.Value != ")" && previous.Value != "]" {
		return false
	}
	next := tokens[at+1]
	switch {
	case next.Value == ",", next.Value == ".", next.is("FROM"), next.Type == lexer.TokenSemicolon:
		return false
	case setOperators[strings.ToUpper(token.Value)]:
		// Oracle's `a MULTISET UNION b` is one expression.
		return !previous.is("MULTISET") && (next.Value == "(" || queryStarts[strings.ToUpper(next.Value)])
	case token.is("GROUP"):
		// `percentile_cont(0.5) WITHIN GROUP (ORDER BY x)` is one expression.
		return !previous.is("WITHIN")
	}
	return true
}
