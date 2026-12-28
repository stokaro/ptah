package lexer

import "strings"

// IsLineComment reports a comment that runs to the end of its line, such as
// `-- note`, as opposed to a block comment. The token ends before the line
// ending, so the white space after it keeps the tokens around it apart.
func (tt *Token) IsLineComment() bool {
	return tt.Type == TokenComment && !strings.HasPrefix(tt.Value, "/*")
}

// SourceText returns the text of tokens, a run the lexer emitted in order,
// from the first token that is neither white space nor a comment to the last
// one, as the input holds it but without the line comments inside it.
//
// It is the text of a captured expression that a renderer writes back into a
// statement, where a line comment would comment out the rest of the line: a
// sort key written `id -- key` would render `ORDER BY id -- key;`, and a
// condition `v > 0 -- note` would render `CHECK (v > 0 -- note),`. A block
// comment inside the run ends where it opens and stays.
func SourceText(tokens []Token) string {
	first, last := -1, -1
	for i := range tokens {
		if tokens[i].Type != TokenWhitespace && tokens[i].Type != TokenComment {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if first < 0 {
		return ""
	}
	var text strings.Builder
	for i := first; i <= last; i++ {
		if !tokens[i].IsLineComment() {
			text.WriteString(tokens[i].Value)
		}
	}
	return text.String()
}

// StripLineComments removes line comments from source that a parser slices by
// byte offset. It keeps line endings, block comments and quoted markers intact.
// Call it before collecting offsets into the returned text.
func StripLineComments(text string, options Options) string {
	scan := NewLexerWithOptions(text, options)
	var result strings.Builder
	start := 0
	for token := scan.NextToken(); token.Type != TokenEOF; token = scan.NextToken() {
		if token.IsLineComment() {
			result.WriteString(text[start:token.Start])
			start = token.End
		}
	}
	if start == 0 {
		return text
	}
	result.WriteString(text[start:])
	return result.String()
}
