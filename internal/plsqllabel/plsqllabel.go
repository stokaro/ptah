// Package plsqllabel reads the labels an anonymous PL/SQL block may start
// with, `<<main>> DECLARE ... BEGIN ... END main;`, for the checks that decide
// from the first word of a statement what it is.
package plsqllabel

import (
	"strings"

	"ptah.run/internal/lexer"
)

// Skip returns tokens, the significant tokens of a statement, without the
// <<label>>s they start with. A text that opens a label and does not close it
// is returned as it is.
func Skip(tokens []lexer.Token) []lexer.Token {
	for {
		rest, ok := skipOne(tokens)
		if !ok {
			return tokens
		}
		tokens = rest
	}
}

func skipOne(tokens []lexer.Token) ([]lexer.Token, bool) {
	rest, ok := skipBrackets(tokens, "<")
	if !ok || len(rest) == 0 || rest[0].Type != lexer.TokenIdentifier && !strings.HasPrefix(rest[0].Value, `"`) {
		return nil, false
	}
	return skipBrackets(rest[1:], ">")
}

// skipBrackets skips the two brackets that open or close a label, which the
// lexer reads as one token or as two.
func skipBrackets(tokens []lexer.Token, bracket string) ([]lexer.Token, bool) {
	switch {
	case len(tokens) > 0 && tokens[0].MatchOperatorValue(bracket+bracket):
		return tokens[1:], true
	case len(tokens) > 1 && tokens[0].MatchOperatorValue(bracket) && tokens[1].MatchOperatorValue(bracket):
		return tokens[2:], true
	default:
		return nil, false
	}
}
