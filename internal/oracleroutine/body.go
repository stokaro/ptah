package oracleroutine

import (
	"iter"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Body takes the body out of the text ALL_SOURCE stored.
//
// ALL_SOURCE keeps the statement WITHOUT its `CREATE OR REPLACE` prefix, so
// the text starts at the header:
//
//	FUNCTION fn_double(p IN NUMBER) RETURN NUMBER IS
//	BEGIN
//	  RETURN p * 2;
//	END;
//
// The header ends at the first IS or AS standing at parenthesis depth zero --
// PL/SQL treats the two words as synonyms there -- and everything after it is
// the body. Depth is what keeps a parameter's own mode out of the way: `IN`
// never matches, but a default expression may contain anything, and it lives
// inside the parentheses.
//
// Taking the FIRST match rather than the last is the decision that matters. A
// body's own `AS` -- in `SELECT 1 AS ok` -- stands at depth zero too, and the
// last-match rule would hand back the tail of the body as the whole routine.
// The header has exactly one such word before the body starts, so first is
// exact.
//
// This is exact for a routine Ptah wrote, because the text the catalog hands
// back is Ptah's own rendering. For one written by someone else it is
// best-effort, and the comparator's answer for a miss is a body difference
// rather than a wrong statement.
func Body(source string) string {
	for word := range words(source) {
		if word.endsHeader() {
			return strings.TrimSpace(source[word.end:])
		}
	}
	return strings.TrimSpace(source)
}

// word is one word of a routine's text, in upper case, with the depth of the
// parentheses it stands in.
type word struct {
	text       string
	start, end int
	depth      int
}

// endsHeader reports the IS or AS that opens the body.
func (w word) endsHeader() bool { return w.depth == 0 && (w.text == "IS" || w.text == "AS") }

// words yields the words of source outside its comments, literals and quoted
// names.
func words(source string) iter.Seq[word] {
	return func(yield func(word) bool) {
		depth := 0
		for token := range tokens(source) {
			switch {
			case token.MatchOperatorValue("("):
				depth++
			case token.MatchOperatorValue(")"):
				depth--
			case token.Type == lexer.TokenIdentifier:
				if !yield(word{text: strings.ToUpper(token.Value), start: token.Start, end: token.End, depth: depth}) {
					return
				}
			}
		}
	}
}

// tokens yields the tokens of source, a text of PL/SQL.
func tokens(source string) iter.Seq[lexer.Token] {
	return func(yield func(lexer.Token) bool) {
		scan := lexer.NewLexerWithOptions(source, dialectlexer.Options(platform.Oracle))
		for token := scan.NextToken(); token.Type != lexer.TokenEOF; token = scan.NextToken() {
			if !yield(token) {
				return
			}
		}
	}
}
