package lexer_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
)

// TestLexer_NameChars reads a character NameChars lists as part of a name
// after the name's first character, as Oracle reads the number sign: Oracle
// Free 23.26.4 creates A#B for `CREATE TABLE a#b`, F# for f#, and the column
// D$E# for d$e#. Standing first, or after a space, the character is not part
// of a name, and Oracle refuses `#g` and `h # i` with ORA-00911. want is the
// first token with the option set, and plain the first token without it.
func TestLexer_NameChars(t *testing.T) {
	oracle := lexer.Options{StandardStrings: true, LineCommentsDeclared: true, DollarNames: true, NameChars: "$#"}
	for _, test := range []struct {
		name  string
		input string
		want  lexer.Token
		plain lexer.Token
	}{
		{
			name:  "a number sign inside a name",
			input: "a#b (x NUMBER)",
			want:  lexer.Token{Type: lexer.TokenIdentifier, Value: "a#b"},
			plain: lexer.Token{Type: lexer.TokenIdentifier, Value: "a"},
		},
		{
			name:  "a number sign at the end of a name",
			input: "f# (x NUMBER)",
			want:  lexer.Token{Type: lexer.TokenIdentifier, Value: "f#"},
			plain: lexer.Token{Type: lexer.TokenIdentifier, Value: "f"},
		},
		{
			name:  "a dollar sign and a number sign",
			input: "d$e# NUMBER",
			want:  lexer.Token{Type: lexer.TokenIdentifier, Value: "d$e#"},
			plain: lexer.Token{Type: lexer.TokenIdentifier, Value: "d$e"},
		},
		{
			name:  "a number sign first",
			input: "#g (x NUMBER)",
			want:  lexer.Token{Type: lexer.TokenOperator, Value: "#"},
			plain: lexer.Token{Type: lexer.TokenOperator, Value: "#"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			read := lexer.NewLexerWithOptions(test.input, oracle).NextToken()
			without := oracle
			without.NameChars = ""
			plain := lexer.NewLexerWithOptions(test.input, without).NextToken()

			c.Assert(lexer.Token{Type: read.Type, Value: read.Value}, qt.Equals, test.want)
			c.Assert(lexer.Token{Type: plain.Type, Value: plain.Value}, qt.Equals, test.plain)
		})
	}
}
