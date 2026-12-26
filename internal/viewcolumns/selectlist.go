package viewcolumns

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// listToken is one token of a body other than white space and comments, and
// how many parentheses and brackets it is inside. An opening one and the one
// that closes it count as outside themselves.
type listToken struct {
	lexer.Token
	depth int
}

// word reports a token written without quotes: a keyword, a name or a number.
func (t listToken) word() bool {
	return t.Type == lexer.TokenIdentifier && !t.quoted()
}

// quoted reports a string or a quoted name.
func (t listToken) quoted() bool {
	return t.Type == lexer.TokenString || t.Type == lexer.TokenIdentifier && t.Value != "" && strings.ContainsAny(t.Value[:1], "\"`[")
}

// is reports the keyword word, in any letter case.
func (t listToken) is(word string) bool {
	return t.word() && strings.EqualFold(t.Value, word)
}

// names reports a token that can be an alias: a name, quoted or not. A string
// in single quotes can be one on some servers and a literal on every one, as in
// `DATE '2020-01-01'`, so it is not taken for one.
func (t listToken) names() bool {
	return isAliasIdentifier(t.Value)
}

// continues reports a word that can follow an expression only as a part of
// it: PostgreSQL's keywords that are no column name without AS, such as the
// ones that end `double precision` and `INTERVAL '1' DAY`, and the END of a
// CASE.
func (t listToken) continues() bool {
	return t.word() && continuationWords[strings.ToUpper(t.Value)]
}

func wordSet(words string) map[string]bool {
	set := make(map[string]bool)
	for word := range strings.FieldsSeq(words) {
		set[word] = true
	}
	return set
}

var (
	// continuationWords end an expression and never name it without AS.
	continuationWords = wordSet("ARRAY CHAR CHARACTER DAY END HOUR ISNULL MINUTE MONTH NOTNULL PRECISION SECOND VARYING YEAR")
	// operandFollows are the words after which an operand or a name of the
	// expression follows, so what comes next is no alias.
	operandFollows = wordSet("ALL AND ANY AT BETWEEN BINARY CASE COLLATE DISTINCT DIV ELSE ESCAPE FILTER FROM GLOB ILIKE IN IS LIKE " +
		"MATCH MEMBER MOD NOT OF OR OVER PRIOR REGEXP RLIKE SIMILAR SOME SYMMETRIC THEN TO WHEN WITHIN XOR")
	// literalWords are values, which stand where an operand does.
	literalWords = wordSet("CURRENT_CATALOG CURRENT_DATE CURRENT_ROLE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER DEFAULT FALSE " +
		"LOCALTIME LOCALTIMESTAMP NULL SESSION_USER TRUE")
	// listEnds are the words that end a select list at its top level.
	listEnds = wordSet("EXCEPT FETCH FOR FROM GROUP HAVING INTERSECT INTO LIMIT OFFSET ORDER UNION WHERE WINDOW")
)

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
		case token.depth == 0 && endsList(tokens, at):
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
		tokens = append(tokens, listToken{Token: token, depth: depth})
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
// of the select list but the start of what follows it.
func endsList(tokens []listToken, at int) bool {
	token := tokens[at]
	if token.Type == lexer.TokenSemicolon {
		return true
	}
	previous := tokens[at-1]
	switch {
	case !token.word() || previous.Value == ".":
		return false
	case token.is("FROM"):
		// `a IS DISTINCT FROM b` compares; the list goes on.
		return !previous.is("DISTINCT")
	case token.is("GROUP"):
		// `percentile_cont(0.5) WITHIN GROUP (ORDER BY x)` is one expression.
		return !previous.is("WITHIN")
	case token.is("MINUS"):
		// Oracle's EXCEPT, and an ordinary name elsewhere.
		return at+1 < len(tokens) && (tokens[at+1].is("SELECT") || tokens[at+1].Value == "(")
	}
	return listEnds[strings.ToUpper(token.Value)]
}
