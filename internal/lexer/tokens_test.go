package lexer_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/lexer"
)

// bracketed reads square brackets as operators and the quoting of PostgreSQL.
var bracketed = lexer.Options{StandardStrings: true, NestedBlockComments: true}

func values(tokens []lexer.Token) []string {
	var read []string
	for _, token := range tokens {
		read = append(read, token.Value)
	}
	return read
}

func TestSignificant(t *testing.T) {
	tests := []struct {
		name, text string
		want       []string
	}{
		{name: "nothing"},
		{name: "a comment alone", text: " /* a */ -- b\n"},
		{name: "a statement", text: "SELECT /* a */ 'x -- y', \"b\" -- c\n FROM t;", want: []string{"SELECT", "'x -- y'", ",", `"b"`, "FROM", "t", ";"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			tokens := lexer.Significant(test.text, bracketed)

			c.Assert(values(tokens), qt.DeepEquals, test.want)
			c.Assert(len(tokens) == 0, qt.Equals, tokens == nil)
		})
	}
}

func TestSignificant_KeepsWhereATokenStands(t *testing.T) {
	c := qt.New(t)
	const text = "a /* b */ c"

	tokens := lexer.Significant(text, bracketed)

	c.Assert(tokens, qt.HasLen, 2)
	c.Assert(text[tokens[1].Start:tokens[1].End], qt.Equals, "c")
}

func TestWithoutSemicolons(t *testing.T) {
	c := qt.New(t)

	c.Assert(values(lexer.WithoutSemicolons(lexer.Significant("a; b ;;", bracketed))), qt.DeepEquals, []string{"a", "b"})
}

func TestClosing_HappyPath(t *testing.T) {
	tests := []struct {
		name, text string
		open, want int
	}{
		{name: "parentheses", text: "(a)", want: 2},
		{name: "nested ones", text: "f((a), b) c", open: 1, want: 7},
		{name: "the inner ones", text: "f((a), b)", open: 2, want: 4},
		{name: "past a bracket of another kind", text: "(a[1)", want: 4},
		{name: "square brackets", text: "x[a[1]]", open: 1, want: 6},
		{name: "braces", text: "{a: {b}}", want: 6},
		{name: "not in a string", text: "(')')", want: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			tokens := lexer.Significant(test.text, bracketed)

			at, closed := lexer.Closing(tokens, test.open)

			c.Assert(closed, qt.IsTrue)
			c.Assert(at, qt.Equals, test.want, qt.Commentf("%q", values(tokens)))
		})
	}
}

func TestClosing_NothingCloses(t *testing.T) {
	tests := []struct {
		name, text string
		open       int
	}{
		{name: "an open group", text: "(a (b)"},
		{name: "a closing one", text: ") (a)"},
		{name: "a word", text: "a (b)"},
		{name: "a string", text: "'(' )"},
		{name: "past the end", text: "(a)", open: 3},
		{name: "before the start", text: "(a)", open: -1},
		{name: "no tokens"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			at, closed := lexer.Closing(lexer.Significant(test.text, bracketed), test.open)

			c.Assert(closed, qt.IsFalse)
			c.Assert(at, qt.Equals, 0)
		})
	}
}

// A keyword is an unquoted word. Every quoted spelling of one is a name, and a
// string constant is a value.
func TestKeywordsAt(t *testing.T) {
	names := lexer.Options{BracketIdentifiers: true, UnicodeQuotes: true}
	tests := []struct {
		name, text string
		index      int
		words      []string
		want       bool
	}{
		{name: "in any case", text: "Drop TABLE t", words: []string{"DROP", "TABLE"}, want: true},
		{name: "further on", text: "drop table if exists t", index: 2, words: []string{"IF", "EXISTS"}, want: true},
		{name: "to the end", text: "a b", index: 1, words: []string{"B"}, want: true},
		{name: "past the end", text: "a b", index: 1, words: []string{"B", "C"}},
		{name: "before the start", text: "a", index: -1, words: []string{"A"}},
		{name: "another word", text: "drop view", words: []string{"DROP", "TABLE"}},
		{name: "in double quotes", text: `"drop" table`, words: []string{"DROP"}},
		{name: "in backticks", text: "`drop` table", words: []string{"DROP"}},
		{name: "in square brackets", text: "[drop] table", words: []string{"DROP"}},
		{name: "in typographic quotes", text: "\u201cdrop\u201d table", words: []string{"DROP"}},
		{name: "a string constant", text: "'drop' table", words: []string{"DROP"}},
		{name: "a long s", text: "\u017fet x", words: []string{"SET"}},
		{name: "no words", text: "a", index: 1, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			c.Assert(lexer.KeywordsAt(lexer.Significant(test.text, names), test.index, test.words...), qt.Equals, test.want)
		})
	}
}
