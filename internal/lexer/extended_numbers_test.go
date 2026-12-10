package lexer_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
)

// Each number form ClickHouse reads, measured on 26.11 and 24.10 through
// formatQuery, read with ExtendedNumbers and without it. A word character
// after a number makes one name of the word, as 1abc and 0x_20 are names to
// the server; a word that holds a sign or a dot as well is a malformed number
// the server refuses, and stays one token.
func TestLexer_ExtendedNumbers(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		with    []string
		without []string
	}{
		{
			name:    "an exponent with a sign",
			text:    "1e-100 1E+3",
			with:    []string{"Identifier:1e-100", "Identifier:1E+3"},
			without: []string{"Identifier:1", "Identifier:e", "Operator:-", "Identifier:100", "Identifier:1", "Identifier:E", "Operator:+", "Identifier:3"},
		},
		{
			name:    "an exponent without a sign",
			text:    "1e9 1.5e3 1.e5",
			with:    []string{"Identifier:1e9", "Identifier:1.5e3", "Identifier:1.e5"},
			without: []string{"Identifier:1", "Identifier:e9", "Identifier:1.5", "Identifier:e3", "Identifier:1.", "Identifier:e5"},
		},
		{
			name:    "hexadecimal and binary prefixes in either case",
			text:    "0x2000 0X2000 0b101 0B101",
			with:    []string{"Identifier:0x2000", "Identifier:0X2000", "Identifier:0b101", "Identifier:0B101"},
			without: []string{"Identifier:0", "Identifier:x2000", "Identifier:0", "Identifier:X2000", "Identifier:0", "Identifier:b101", "Identifier:0", "Identifier:B101"},
		},
		{
			name:    "a hexadecimal fraction and exponent",
			text:    "0x1.8p3 0x10P-1",
			with:    []string{"Identifier:0x1.8p3", "Identifier:0x10P-1"},
			without: []string{"Identifier:0", "Identifier:x1", "Operator:.", "Identifier:8", "Identifier:p3", "Identifier:0", "Identifier:x10P", "Operator:-", "Identifier:1"},
		},
		{
			name:    "underscores between digits",
			text:    "1_000 1_000.5 1e1_0 0b1_0",
			with:    []string{"Identifier:1_000", "Identifier:1_000.5", "Identifier:1e1_0", "Identifier:0b1_0"},
			without: []string{"Identifier:1", "Identifier:_000", "Identifier:1", "Identifier:_000", "Operator:.", "Identifier:5", "Identifier:1", "Identifier:e1_0", "Identifier:0", "Identifier:b1_0"},
		},
		{
			name:    "names that begin with digits",
			text:    "1abc 1e 0x_20 1_ 1__0 1e5e5",
			with:    []string{"Identifier:1abc", "Identifier:1e", "Identifier:0x_20", "Identifier:1_", "Identifier:1__0", "Identifier:1e5e5"},
			without: []string{"Identifier:1", "Identifier:abc", "Identifier:1", "Identifier:e", "Identifier:0", "Identifier:x_20", "Identifier:1", "Identifier:_", "Identifier:1", "Identifier:__0", "Identifier:1", "Identifier:e5e5"},
		},
		{
			// The server reads `0x`.5 as an element of a tuple named 0x.
			name:    "a prefix with no digit after it",
			text:    "0x.5 0b.1",
			with:    []string{"Identifier:0x", "Operator:.", "Identifier:5", "Identifier:0b", "Operator:.", "Identifier:1"},
			without: []string{"Identifier:0", "Identifier:x", "Operator:.", "Identifier:5", "Identifier:0", "Identifier:b", "Operator:.", "Identifier:1"},
		},
		{
			// The server refuses 1e-100abc as a wrong number and reads 1.5.5
			// as tupleElement(1.5, 5).
			name:    "a malformed number",
			text:    "1e-100abc 1.5.5",
			with:    []string{"Identifier:1e-100abc", "Identifier:1.5", "Operator:.", "Identifier:5"},
			without: []string{"Identifier:1", "Identifier:e", "Operator:-", "Identifier:100", "Identifier:abc", "Identifier:1.5.5"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(meaningful(test.text, lexer.Options{ExtendedNumbers: true}), qt.DeepEquals, test.with)
			c.Assert(meaningful(test.text, lexer.Options{}), qt.DeepEquals, test.without)
		})
	}
}
