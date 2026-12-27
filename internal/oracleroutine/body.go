package oracleroutine

import (
	"iter"
	"strings"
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
// parentheses it stands in. The assignment := is a word too.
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
		for i := 0; i < len(source); i++ {
			switch {
			case source[i] == '(':
				depth++
			case source[i] == ')':
				depth--
			case source[i] == '\'' || source[i] == '"':
				i = skipQuoted(source, i, source[i])
			case strings.HasPrefix(source[i:], "--"):
				i = skipLineComment(source, i)
			case strings.HasPrefix(source[i:], "/*"):
				i = skipBlockComment(source, i)
			case strings.HasPrefix(source[i:], ":="):
				if !yield(word{text: ":=", start: i, end: i + 2, depth: depth}) {
					return
				}
				i++
			case isIdentifierByte(source[i]):
				start := i
				for i+1 < len(source) && isIdentifierByte(source[i+1]) {
					i++
				}
				if !yield(word{text: strings.ToUpper(source[start : i+1]), start: start, end: i + 1, depth: depth}) {
					return
				}
			}
		}
	}
}

// skipQuoted returns the index of the closing quote of the literal or quoted
// identifier that starts at open, or the last index when it is unterminated.
// A doubled quote is an escape and does not close it.
func skipQuoted(source string, open int, quote byte) int {
	for i := open + 1; i < len(source); i++ {
		if source[i] != quote {
			continue
		}
		if i+1 < len(source) && source[i+1] == quote {
			i++
			continue
		}
		return i
	}
	return len(source) - 1
}

// skipLineComment returns the index of the newline that ends the comment, or
// the last index when the comment runs to the end of the text.
func skipLineComment(source string, start int) int {
	if end := strings.IndexByte(source[start:], '\n'); end >= 0 {
		return start + end
	}
	return len(source) - 1
}

// skipBlockComment returns the index of the last byte of the closing marker, or
// the last index when the comment is unterminated.
func skipBlockComment(source string, start int) int {
	if end := strings.Index(source[start+2:], "*/"); end >= 0 {
		return start + 2 + end + 1
	}
	return len(source) - 1
}

func isIdentifierByte(b byte) bool {
	switch {
	case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9':
		return true
	case b == '_', b == '$', b == '#':
		return true
	default:
		return false
	}
}

// ParameterCarriesDefault reports whether a parameter list declares a default
// value.
//
// PL/SQL spells one two ways, `p IN NUMBER DEFAULT 1` and `p IN NUMBER := 1`,
// and the catalog reports neither: ALL_ARGUMENTS.DEFAULTED says 'Y' and the
// value appears nowhere. A routine created with one therefore reads back
// without it and is replanned on every run, which is why the renderer names the
// shape and creates nothing instead.
//
// Quoted text is skipped so that a default that is itself a string containing
// the word cannot be missed, and so a body is not searched -- this is given the
// parameter list only.
func ParameterCarriesDefault(parameters string) bool {
	for word := range words(parameters) {
		if word.text == ":=" || word.text == "DEFAULT" {
			return true
		}
	}
	return false
}
