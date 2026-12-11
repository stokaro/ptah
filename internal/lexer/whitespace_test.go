package lexer_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
)

// Measured on ClickHouse 26.11 and 24.10: the server skips U+200B, a format
// character, between tokens, so `remote\u200b(` calls remote, and refuses
// U+1680, which the Unicode White_Space set holds. A lexer given the server's
// set reads both as the server does; without the option it reads
// White_Space, and U+200B is an operator character there.
func TestLexer_Whitespace(t *testing.T) {
	listed := lexer.Options{Whitespace: "\u00a0\u200b"}
	tests := []struct {
		name    string
		text    string
		with    []string
		without []string
	}{
		{
			name:    "a listed format character",
			text:    "remote\u200b(",
			with:    []string{"Identifier:remote", "Operator:("},
			without: []string{"Identifier:remote", "Operator:\u200b", "Operator:("},
		},
		{
			name:    "a listed space",
			text:    "a\u00a0b",
			with:    []string{"Identifier:a", "Identifier:b"},
			without: []string{"Identifier:a", "Identifier:b"},
		},
		{
			name:    "a White_Space character the list leaves out",
			text:    "a\u1680b",
			with:    []string{"Identifier:a", "Operator:\u1680", "Identifier:b"},
			without: []string{"Identifier:a", "Identifier:b"},
		},
		{
			name:    "ASCII whitespace",
			text:    "a\t\v\f\r\n b",
			with:    []string{"Identifier:a", "Identifier:b"},
			without: []string{"Identifier:a", "Identifier:b"},
		},
		{
			name:    "a run of listed characters is one token",
			text:    "FROM\u200b\u00a0 \u200bdb",
			with:    []string{"Identifier:FROM", "Identifier:db"},
			without: []string{"Identifier:FROM", "Operator:\u200b", "Operator:\u200b", "Identifier:db"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(meaningful(test.text, listed), qt.DeepEquals, test.with)
			c.Assert(meaningful(test.text, lexer.Options{}), qt.DeepEquals, test.without)
		})
	}
}
