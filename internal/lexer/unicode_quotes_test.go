package lexer_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
)

// Measured on ClickHouse 26.11 and 24.10: a left single quote opens a string
// and a left double quote a name, each closed by its right mate alone, with no
// escape inside. Without the option each quote is an operator character, so a
// /* inside one reads as a comment the server never opens.
func TestLexer_UnicodeQuotes(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		with    []string
		without []string
	}{
		{
			name:    "a string that holds a comment marker",
			text:    "a ‘/*’ b",
			with:    []string{"Identifier:a", "String:‘/*’", "Identifier:b"},
			without: []string{"Identifier:a", "Operator:‘", "Comment:/*’ b"},
		},
		{
			name:    "a name that holds a comment marker",
			text:    "a “/*” b",
			with:    []string{"Identifier:a", "Identifier:“/*”", "Identifier:b"},
			without: []string{"Identifier:a", "Operator:“", "Comment:/*” b"},
		},
		{
			name:    "a backslash before the closing quote",
			text:    "‘a\\’ b",
			with:    []string{"String:‘a\\’", "Identifier:b"},
			without: []string{"Operator:‘", "Identifier:a", "Operator:\\", "Operator:’", "Identifier:b"},
		},
		{
			name:    "a straight quote inside",
			text:    "‘it's’ b",
			with:    []string{"String:‘it's’", "Identifier:b"},
			without: []string{"Operator:‘", "Identifier:it", "String:'s’ b"},
		},
		{
			name:    "a right quote opens nothing",
			text:    "’a’ b",
			with:    []string{"Operator:’", "Identifier:a", "Operator:’", "Identifier:b"},
			without: []string{"Operator:’", "Identifier:a", "Operator:’", "Identifier:b"},
		},
		{
			name:    "an unclosed quote runs to the end",
			text:    "a ‘b; c",
			with:    []string{"Identifier:a", "String:‘b; c"},
			without: []string{"Identifier:a", "Operator:‘", "Identifier:b", "Semicolon:;", "Identifier:c"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(meaningful(test.text, lexer.Options{UnicodeQuotes: true}), qt.DeepEquals, test.with)
			c.Assert(meaningful(test.text, lexer.Options{}), qt.DeepEquals, test.without)
		})
	}
}

func TestStringValue_UnicodeQuotes_HappyPath(t *testing.T) {
	tests := []struct {
		name    string
		literal string
		want    string
	}{
		{name: "a comment marker", literal: "‘/*’", want: "/*"},
		{name: "a backslash", literal: "‘a\\’", want: "a\\"},
		{name: "an empty string", literal: "‘’", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := lexer.StringValue(test.literal, lexer.Options{UnicodeQuotes: true})

			c.Assert(ok, qt.IsTrue)
			c.Assert(got, qt.Equals, test.want)
		})
	}
}

func TestStringValue_UnicodeQuotes_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		literal string
		options lexer.Options
	}{
		{name: "an unclosed string", literal: "‘a", options: lexer.Options{UnicodeQuotes: true}},
		{name: "a closing quote inside", literal: "‘a’b’", options: lexer.Options{UnicodeQuotes: true}},
		{name: "without the option", literal: "‘a’", options: lexer.Options{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got, ok := lexer.StringValue(test.literal, test.options)

			c.Assert(ok, qt.IsFalse)
			c.Assert(got, qt.Equals, "")
		})
	}
}
