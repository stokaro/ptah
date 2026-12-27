package atlasmigrateimport

import (
	"slices"
	"strings"

	"ptah.run/internal/lexer"
)

// dropSeparatorBlankLines keeps the format's existing normalization of space
// between statements. A directory can be imported without a target dialect, so
// keep a line as written whenever a supported quoting rule can put it inside a
// token. In particular, a backslash can escape a quote or be the last byte of
// a standard string.
func dropSeparatorBlankLines(sql string) []string {
	readers := importTokenReaders(sql)
	var out []string
	offset := 0
	for line := range strings.SplitSeq(sql, "\n") {
		if strings.TrimSpace(line) != "" || offset < len(sql) &&
			slices.ContainsFunc(readers, func(reader *importTokenReader) bool {
				return reader.contains(offset)
			}) {
			out = append(out, line)
		}
		offset += len(line) + 1
	}
	return out
}

func importTokenReaders(sql string) []*importTokenReader {
	standard := lexer.Options{
		StandardStrings: true, PostgreSQLEscapeStrings: true, AlternativeQuoting: true,
		NestedBlockComments: true, NonASCIINames: true, LineCommentsDeclared: true,
	}
	mysql := lexer.Options{
		StandardStrings: true, BackslashEscapes: true, PostgreSQLEscapeStrings: true, LiteralBacktickBackslashes: true,
		DollarNames: true, RoutineSourceDollarQuotes: true, DigitLeadingNames: true, NonASCIINames: true,
		RequireWhitespaceAfterDashDash: true, LineCommentsDeclared: true, LineComments: []string{"#"},
		LineCommentsEndAtLineFeed: true,
	}
	heredoc := lexer.Options{
		StandardStrings: true, BackslashEscapes: true, UnicodeQuotes: true,
		DollarTags: lexer.HeredocDollarTags, LineCommentsDeclared: true, LineComments: []string{"#", "//"},
	}
	modes := []lexer.Options{standard, mysql, heredoc}
	if strings.ContainsRune(sql, '[') {
		brackets := standard
		brackets.BracketIdentifiers = true
		modes = append(modes, brackets)
	}
	if strings.ContainsRune(sql, '\\') {
		mysql.BackslashEscapes = false
		modes = append(modes, mysql)
	}
	readers := make([]*importTokenReader, 0, len(modes))
	for _, mode := range modes {
		readers = append(readers, &importTokenReader{lexer: lexer.NewLexerWithOptions(sql, mode)})
	}
	return readers
}

// importTokenReader advances only as far as the blank line being checked.
type importTokenReader struct {
	lexer *lexer.Lexer
	token lexer.Token
}

func (r *importTokenReader) contains(offset int) bool {
	for r.token.End <= offset && r.token.Type != lexer.TokenEOF {
		r.token = r.lexer.NextToken()
	}
	return r.token.Type != lexer.TokenWhitespace && r.token.Start < offset && offset < r.token.End
}
