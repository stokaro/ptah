package lexer

import "slices"

// Significant returns the tokens of text in order, without whitespace and
// comments, and nil for a text that holds nothing else.
func Significant(text string, options Options) []Token {
	scanner := NewLexerWithOptions(text, options)
	// SQL averages a token for every few bytes; sized so, the slice is rarely
	// grown.
	tokens := make([]Token, 0, max(len(text)/4, 8))
	for token := scanner.NextToken(); token.Type != TokenEOF; token = scanner.NextToken() {
		if token.Type != TokenWhitespace && token.Type != TokenComment {
			tokens = append(tokens, token)
		}
	}
	if len(tokens) == 0 {
		return nil
	}
	return tokens
}

// WithoutSemicolons removes the semicolons from tokens, for a reader of one
// statement, and reuses its array.
func WithoutSemicolons(tokens []Token) []Token {
	return slices.DeleteFunc(tokens, func(token Token) bool { return token.Type == TokenSemicolon })
}

// Closing returns the index in tokens of the bracket that closes the one at
// open: a parenthesis, a square bracket or a brace. Only brackets of that kind
// are counted. It is false when no bracket opens at open and when nothing closes
// the one that does.
func Closing(tokens []Token, open int) (int, bool) {
	if open < 0 || open >= len(tokens) || tokens[open].Type != TokenOperator {
		return 0, false
	}
	var closing string
	opening := tokens[open].Value
	switch opening {
	case "(":
		closing = ")"
	case "[":
		closing = "]"
	case "{":
		closing = "}"
	default:
		return 0, false
	}
	depth := 0
	for index := open; index < len(tokens); index++ {
		switch {
		case tokens[index].MatchOperatorValue(opening):
			depth++
		case tokens[index].MatchOperatorValue(closing):
			if depth--; depth == 0 {
				return index, true
			}
		}
	}
	return 0, false
}

// KeywordsAt reports whether words stand in tokens from index on, one token
// each and in order. A word matches an unquoted word without regard to ASCII
// case, and nothing else: a name in any quotes and a string constant that spell
// it are no keyword. No words match at every index, the end included.
func KeywordsAt(tokens []Token, index int, words ...string) bool {
	if index < 0 || index+len(words) > len(tokens) {
		return false
	}
	for offset, word := range words {
		if !tokens[index+offset].MatchIdentifierValue(word) {
			return false
		}
	}
	return true
}
