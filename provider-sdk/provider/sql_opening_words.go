package provider

import (
	"strings"
	"unicode"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// opensWithClaim reports whether the text of an engine's clause or statement
// opens with the words of its claim. The host matches a claim against the
// tokens of its lexer, so white space and comments may stand in front of each
// word. An engine without lexical rules has text the host may read by rules
// the SDK does not know, so either reading of a nested block comment is
// enough there, and a # opens a comment, as it does in the host's lexer.
//
// It checks the claimed words alone. The shared frontend and the provider's
// own grammar decide how to read the rest.
func opensWithClaim(engine *protocol.Engine, text string, words []string) bool {
	if lexical := engine.GetQueryDialect().GetLexical(); lexical != nil {
		return opensWith(text, words, sqlTrivia{nested: lexical.GetNestedComments()})
	}
	return opensWith(text, words, sqlTrivia{hash: true}) || opensWith(text, words, sqlTrivia{hash: true, nested: true})
}

// opensWith reports whether text opens with words, each after the trivia it
// may have in front.
func opensWith(text string, words []string, trivia sqlTrivia) bool {
	for _, word := range words {
		text = trivia.skip(text)
		if len(text) < len(word) || !strings.EqualFold(text[:len(word)], word) {
			return false
		}
		text = text[len(word):]
		if text != "" && wordByte(text[0]) {
			return false
		}
	}
	return true
}

// wordByte reports whether b continues a claim word.
func wordByte(b byte) bool {
	return b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '_'
}

// sqlTrivia is what separates two words of SQL beside white space: a --
// comment, a block comment, which holds block comments of its own where nested
// is set, and a # comment where hash is set.
type sqlTrivia struct {
	nested, hash bool
}

// skip returns text without the white space and comments it opens with. A
// block comment nothing closes takes the rest of the text.
func (t sqlTrivia) skip(text string) string {
	for {
		text = strings.TrimLeftFunc(text, unicode.IsSpace)
		switch {
		case strings.HasPrefix(text, "--"), t.hash && strings.HasPrefix(text, "#"):
			line := strings.IndexAny(text, "\r\n")
			if line < 0 {
				return ""
			}
			text = text[line:]
		case strings.HasPrefix(text, "/*"):
			text = t.afterBlockComment(text[len("/*"):])
		default:
			return text
		}
	}
}

// afterBlockComment returns what follows the block comment whose content text
// opens with.
func (t sqlTrivia) afterBlockComment(text string) string {
	for depth := 1; depth > 0; {
		closing := strings.Index(text, "*/")
		if closing < 0 {
			return ""
		}
		if opening := strings.Index(text, "/*"); t.nested && opening >= 0 && opening < closing {
			depth++
			text = text[opening+len("/*"):]
			continue
		}
		depth--
		text = text[closing+len("*/"):]
	}
	return text
}
