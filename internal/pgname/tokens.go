package pgname

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// tokenList is an expression PostgreSQL's lexer has read, whitespace and
// comments left out. Its methods answer what one position holds, and false or
// the position unchanged past the end.
type tokenList []lexer.Token

// significantTokens reads expression the way PostgreSQL's lexer does and keeps
// every token but whitespace and comments.
func significantTokens(expression string) tokenList {
	scanner := lexer.NewLexerWithOptions(expression, dialectlexer.Options(platform.Postgres))
	var tokens tokenList
	for {
		token := scanner.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		default:
			tokens = append(tokens, token)
		}
	}
}

// Tokens reads text the way PostgreSQL's lexer does and returns one entry per
// token, whitespace and comments left out. An unquoted word -- a name or a
// keyword -- is folded as the server folds it, and every other token is kept as
// written, a quoted identifier with its quotes. Operator characters written
// next to each other are one entry, so `<>` and `< >` differ, as they do to
// the server.
//
// Two texts with equal entries are the same text to the server's grammar, so
// they parse to the same tree. The converse does not hold: `(a) + 1` and
// `a + 1` differ here and parse alike, and so do `"a"` and `a`.
func Tokens(text string) []string {
	tokens := significantTokens(text)
	entries := make([]string, 0, len(tokens))
	previousEnd := -1
	for _, token := range tokens {
		value := token.Value
		switch {
		case token.Type == lexer.TokenIdentifier:
			value = FoldUnquoted(value)
		case isOperatorRun(token) && len(entries) > 0 && previousEnd == token.Start &&
			strings.Trim(entries[len(entries)-1], operatorCharacters) == "":
			entries[len(entries)-1] += value
			previousEnd = token.End
			continue
		}
		entries = append(entries, value)
		previousEnd = token.End
	}
	return entries
}

// operatorCharacters are the characters PostgreSQL's lexer reads a run of as
// operators, with the colon of `::` and `:=`.
const operatorCharacters = "~!@#^&|`?+-*/%<>=:"

// isOperatorRun reports whether token is made of operator characters alone.
func isOperatorRun(token lexer.Token) bool {
	return token.Type == lexer.TokenOperator && token.Value != "" &&
		strings.Trim(token.Value, operatorCharacters) == ""
}

// skipQualifiedName returns the position after the dotted name that starts at
// position.
func (t tokenList) skipQualifiedName(position int) int {
	if _, ok := t.nameAt(position); !ok {
		return position
	}
	position++
	for t.operatorAt(position, ".") {
		if _, ok := t.nameAt(position + 1); !ok {
			return position
		}
		position += 2
	}
	return position
}

// SplitIdentitySequence separates the SEQUENCE NAME clause from identity
// options. SQL replay needs the name to resolve guarded declarations. An
// ALTER COLUMN SET plan needs only the remaining sequence options. A
// clause without a readable name returns an empty name and named=true.
func SplitIdentitySequence(options string) (name, remaining string, named bool) {
	if !strings.Contains(strings.ToUpper(options), "SEQUENCE") {
		return "", options, false
	}
	tokens := significantTokens(options)
	for i, token := range tokens {
		if !tokens.keywordAt(i, "sequence") || !tokens.keywordAt(i+1, "name") {
			continue
		}
		first := i + 2
		end := tokens.skipQualifiedName(first)
		if end == first || tokens.operatorAt(end, ".") {
			return "", options, true
		}
		var written strings.Builder
		for _, part := range tokens[first:end] {
			if part.Value == `""` || strings.Count(part.Value, `"`)%2 != 0 {
				return "", options, true
			}
			written.WriteString(part.Value)
		}
		return written.String(), options[:token.Start] + " " + options[tokens[end-1].End:], true
	}
	return "", options, false
}

// skipBalanced returns the position after the closer that balances the opener
// at position.
func (t tokenList) skipBalanced(position int, opener, closer string) int {
	depth := 0
	for ; position < len(t); position++ {
		switch {
		case t.operatorAt(position, opener):
			depth++
		case t.operatorAt(position, closer):
			depth--
			if depth == 0 {
				return position + 1
			}
		}
	}
	return position
}

func (t tokenList) operatorAt(position int, value string) bool {
	return position >= 0 && position < len(t) && t[position].MatchOperatorValue(value)
}

func (t tokenList) stringLiteralAt(position int) bool {
	if position >= len(t) {
		return false
	}
	token := t[position]
	return token.Type == lexer.TokenString && !strings.HasPrefix(token.Value, `"`)
}

// keywordAt reports whether the token at position is word written unquoted.
func (t tokenList) keywordAt(position int, word string) bool {
	return position < len(t) && t[position].Type == lexer.TokenIdentifier &&
		FoldUnquoted(t[position].Value) == word
}

func (t tokenList) keywordIn(position int, words []string) bool {
	for _, word := range words {
		if t.keywordAt(position, word) {
			return true
		}
	}
	return false
}

// nameAt answers the name the token at position spells, as the server stores
// it: a quoted identifier keeps its case, an unquoted one is folded. A number
// is not a name.
func (t tokenList) nameAt(position int) (string, bool) {
	if position >= len(t) {
		return "", false
	}
	token := t[position]
	switch {
	case token.Type == lexer.TokenString && strings.HasPrefix(token.Value, `"`):
		return UnquoteIdentifier(token.Value), true
	case token.Type == lexer.TokenIdentifier && token.Value != "" && !isDigit(token.Value[0]):
		return FoldUnquoted(token.Value), true
	default:
		return "", false
	}
}

// FoldUnquoted folds an unquoted identifier as PostgreSQL does: ASCII letters
// to lower case, every other character kept. The result is the name the
// catalog stores for the identifier.
func FoldUnquoted(value string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, value)
}

// UnquoteIdentifier removes the double quotes around an identifier and undoes
// the doubling of a quote inside it. The result is the name the catalog stores
// for a quoted identifier.
func UnquoteIdentifier(value string) string {
	value = strings.TrimPrefix(value, `"`)
	value = strings.TrimSuffix(value, `"`)
	return strings.ReplaceAll(value, `""`, `"`)
}

func isDigit(character byte) bool {
	return character >= '0' && character <= '9'
}
