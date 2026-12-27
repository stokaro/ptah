package plsqllabel_test

import (
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/plsqllabel"
)

func significant(statement string) []lexer.Token {
	lexr := lexer.NewLexerWithOptions(statement, dialectlexer.Options("oracle"))
	var tokens []lexer.Token
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

func TestSkip(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      string
	}{
		{name: "one label", statement: "<<main>> BEGIN NULL ;", want: "BEGIN NULL ;"},
		{name: "two labels and a comment", statement: "<<a>> /* x */ << b >>\nDECLARE", want: "DECLARE"},
		{name: "a quoted label", statement: `<<"Main">> BEGIN`, want: "BEGIN"},
		{name: "a block without a label", statement: "BEGIN <<l>> NULL", want: "BEGIN < < l > > NULL"},
		{name: "a label that is not closed", statement: "<<main BEGIN", want: "< < main BEGIN"},
		{name: "no name in the brackets", statement: "<<>> BEGIN", want: "< < > > BEGIN"},
		{name: "a label alone", statement: "<<main>>"},
		{name: "nothing"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			words := make([]string, 0)
			for _, token := range plsqllabel.Skip(significant(test.statement)) {
				words = append(words, token.Value)
			}
			c.Assert(strings.Join(words, " "), qt.Equals, test.want)
		})
	}
}
