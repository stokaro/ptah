package provider

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	protocol "ptah.run/provider-sdk/protocol/experimental"
)

// opensWithClaim reports whether the text of an engine's clause or statement
// opens with the words of its claim. The host matches a claim against the
// tokens of its lexer, so white space and comments may stand in front of each
// word, as the engine's lexical rules read them. An engine without lexical
// rules has text the host may read by rules the SDK does not know, so either
// reading of a nested block comment is enough there, and a # opens a comment,
// as it does in the host's lexer.
//
// It checks the claimed words alone. The shared frontend and the provider's
// own grammar decide how to read the rest. It skips every -- and every block
// comment, whatever dash_comment_needs_space and executable_comments say: the
// host's lexer applied both before it sent the text.
func opensWithClaim(engine *protocol.Engine, text string, words []string) bool {
	if lexical := engine.GetQueryDialect().GetLexical(); lexical != nil {
		return opensWith(text, words, statedReading(lexical))
	}
	unstated := claimReading{markers: []string{"#"}}
	nested := unstated
	nested.nested = true
	return opensWith(text, words, unstated) || opensWith(text, words, nested)
}

// statedReading is how the host's lexer separates words under lexical.
func statedReading(lexical *protocol.QueryLexical) claimReading {
	return claimReading{nested: lexical.GetNestedComments(), markers: lexical.GetLineComments(), lineFeed: lexical.GetLineCommentsEndAtLineFeed(),
		spaces: lexical.GetWhitespace(), dollarNames: lexical.GetDollarNames(), nonASCIINames: lexical.GetNonAsciiNames()}
}

// opensWith reports whether text opens with words, each after the white space
// and comments it may have in front.
func opensWith(text string, words []string, reading claimReading) bool {
	for _, word := range words {
		text = reading.skip(text)
		if len(text) < len(word) || !strings.EqualFold(text[:len(word)], word) {
			return false
		}
		text = text[len(word):]
		if text != "" && reading.continues(text[0]) {
			return false
		}
	}
	return true
}

// claimReading is how a claim's words stand in SQL text. Its fields are the
// rules of protocol.QueryLexical that decide it.
type claimReading struct {
	// nested reports that a block comment holds block comments of its own.
	nested bool
	// markers open a line comment, as -- does.
	markers []string
	// lineFeed reports that a carriage return ends no line comment.
	lineFeed bool
	// spaces is the white space outside ASCII, where it is not the Unicode set.
	spaces string
	// dollarNames and nonASCIINames report that a dollar sign, or a character
	// outside ASCII, continues a word.
	dollarNames, nonASCIINames bool
}

// continues reports whether b continues a claim word.
func (r claimReading) continues(b byte) bool {
	return b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '_' ||
		r.dollarNames && b == '$' || r.nonASCIINames && b >= utf8.RuneSelf
}

func (r claimReading) space(ch rune) bool {
	switch {
	case ch < utf8.RuneSelf, r.spaces == "" && !r.nonASCIINames:
		return unicode.IsSpace(ch)
	default:
		return strings.ContainsRune(r.spaces, ch)
	}
}

// opensLineComment reports whether text opens with -- or one of the markers.
func (r claimReading) opensLineComment(text string) bool {
	return strings.HasPrefix(text, "--") || slices.ContainsFunc(r.markers, func(marker string) bool { return strings.HasPrefix(text, marker) })
}

// skip returns text without the white space and comments it opens with. A
// block comment nothing closes takes the rest of the text.
func (r claimReading) skip(text string) string {
	lineEnds := "\r\n"
	if r.lineFeed {
		lineEnds = "\n"
	}
	for {
		text = strings.TrimLeftFunc(text, r.space)
		switch {
		case r.opensLineComment(text):
			line := strings.IndexAny(text, lineEnds)
			if line < 0 {
				return ""
			}
			text = text[line:]
		case strings.HasPrefix(text, "/*"):
			text = r.afterBlockComment(text[len("/*"):])
		default:
			return text
		}
	}
}

// afterBlockComment returns what follows the block comment whose content text
// opens with.
func (r claimReading) afterBlockComment(text string) string {
	for depth := 1; depth > 0; {
		closing := strings.Index(text, "*/")
		if closing < 0 {
			return ""
		}
		if opening := strings.Index(text, "/*"); r.nested && opening >= 0 && opening < closing {
			depth++
			text = text[opening+len("/*"):]
			continue
		}
		depth--
		text = text[closing+len("*/"):]
	}
	return text
}
