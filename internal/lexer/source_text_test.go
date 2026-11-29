package lexer_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
)

// tokensOf returns every token the lexer emits for text, white space and
// comments included, up to the end of the input.
func tokensOf(text string) []lexer.Token {
	lex := lexer.NewLexer(text)
	var tokens []lexer.Token
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		tokens = append(tokens, token)
	}
	return tokens
}

// The text of a run starts and ends at a token that is neither white space nor
// a comment, and leaves out every line comment, so a renderer that writes it
// back into a statement writes nothing that comments out the rest of the line.
// A block comment inside the run stays, and the line ending after a line
// comment keeps the tokens around it apart.
func TestSourceText_HappyPath(t *testing.T) {
	rows := []struct {
		name, text, want string
	}{
		{name: "a trailing line comment", text: "id -- sort key\n", want: "id"},
		{name: "a line comment inside", text: "v > 0 -- note\n  AND w > 0", want: "v > 0 \n  AND w > 0"},
		{name: "a line comment against the next token", text: "v > 0--note\nAND w > 0", want: "v > 0\nAND w > 0"},
		{name: "a block comment inside", text: "v > /* x */ 0", want: "v > /* x */ 0"},
		{name: "comments and space around the run", text: " /* a */ id /* b */ -- c\n ", want: "id"},
		{name: "a string holding a comment marker", text: "s != '-- x'", want: "s != '-- x'"},
		{name: "no token but comments", text: "-- only\n", want: ""},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			got := lexer.SourceText(tokensOf(row.text))

			c.Assert(got, qt.Equals, row.want)
		})
	}
}
