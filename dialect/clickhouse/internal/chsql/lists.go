package chsql

import (
	"slices"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/precedence"
)

// listItem is one top-level element of a comma-separated clause: its text as
// written, its significant tokens, and the key of the operations it holds,
// which is empty where [precedence.Canonical] does not read them.
type listItem struct {
	text      string
	tokens    []string
	canonical string
}

// same reports whether item and other are one expression: equal tokens, or
// the same operations as [precedence.Canonical] reads them under ClickHouse's
// precedence. The second reading is what makes an element written as CASE,
// with ::, with CAST AS or with IS NOT DISTINCT FROM equal to the multiIf,
// caseWithExpression, CAST(x, 'T') or <=> ClickHouse stores for it.
func (item listItem) same(other listItem) bool {
	return slices.Equal(item.tokens, other.tokens) || item.canonical != "" && item.canonical == other.canonical
}

// canonical returns the key [precedence.Canonical] gives expression under
// ClickHouse's precedence, or an empty string where it does not read it.
func canonical(expression string) string {
	key, read := precedence.Canonical(expression, precedence.ClickHouseOperators, dialectlexer.Options(platform.ClickHouse))
	if !read {
		return ""
	}
	return key
}

// significant lexes text as ClickHouse SQL without whitespace and comments.
func significant(text string) []lexer.Token {
	lex := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.ClickHouse))
	var tokens []lexer.Token
	for {
		token := lex.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		}
		tokens = append(tokens, token)
	}
}

// splitList splits tokens of text at commas outside parentheses, brackets and
// braces; a comma inside a string literal is part of the literal's token. Each
// item keeps the text between its first and last token. An empty item, as in
// `a,,b`, has no tokens, which a caller reads as a malformed list.
func splitList(text string, tokens []lexer.Token) []listItem {
	if len(tokens) == 0 {
		return nil
	}
	var items []listItem
	var current []lexer.Token
	closeItem := func() {
		item := listItem{}
		if len(current) > 0 {
			item.text = text[current[0].Start:current[len(current)-1].End]
		}
		for _, token := range current {
			item.tokens = append(item.tokens, token.Value)
		}
		if item.text != "" {
			item.canonical = canonical(item.text)
		}
		items = append(items, item)
		current = nil
	}
	depth := 0
	for _, token := range tokens {
		switch {
		case token.MatchOperatorValue("(") || token.MatchOperatorValue("[") || token.MatchOperatorValue("{"):
			depth++
		case token.MatchOperatorValue(")") || token.MatchOperatorValue("]") || token.MatchOperatorValue("}"):
			depth--
		case depth == 0 && token.MatchOperatorValue(","):
			closeItem()
			continue
		}
		current = append(current, token)
	}
	closeItem()
	return items
}

// keyItems returns the expressions of a key clause. The outer tuple grouping
// and an empty tuple() are read the way [SameKey] reads them, so a key and its
// catalog spelling yield the same expressions: `(a, b)` and `a, b` both hold a
// and b, and `tuple()` holds none. A name written with dots compares as one
// name in each of them ([joinedNames]).
func keyItems(key string) []listItem {
	tokens := significant(key)
	for grouping := keyGrouping(values(tokens)); grouping > 0; grouping = keyGrouping(values(tokens)) {
		tokens = tokens[grouping : len(tokens)-1]
	}
	items := splitList(key, tokens)
	for i := range items {
		joined := joinedNames(items[i].text)
		items[i].tokens, items[i].canonical = values(significant(joined)), canonical(joined)
	}
	return items
}

func values(tokens []lexer.Token) []string {
	result := make([]string, len(tokens))
	for i, token := range tokens {
		result[i] = token.Value
	}
	return result
}
