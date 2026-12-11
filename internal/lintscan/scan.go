// Package lintscan is the statement scanner of migration lint: where a
// statement ends, what is a comment, and the word forms rules read, for each
// built-in dialect. The built-in owners register it as their dialect's
// [ptah.run/core/lintext.Splitter], and the lint host splits with its
// dialect-blind mode a run that names no target.
package lintscan

import (
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlbatch"
	"ptah.run/internal/sqlserverbatch"
)

// Mode selects dialect-specific lexing behavior for the lint scanner.
// SQL comment and string syntax differ between the supported dialects in
// ways that change where statements begin and end, so the scanner cannot be
// dialect-blind: under PostgreSQL's standard_conforming_strings a backslash
// is a literal character (treating it as an escape lets 'C:\' swallow the
// rest of the file), while MySQL treats backslash as an escape and adds the
// # line-comment and /*!...*/ executable-comment forms.
type Mode struct {
	// dialect is the normalized target, carried so the statement splitter can
	// read a compound routine body the way the dialect writes one. Empty is a
	// target nobody named, which recognizes only the dialect-blind form.
	dialect string
	// hashComments makes # start a line comment (MySQL/MariaDB).
	hashComments bool
	// backslashEscapes makes a backslash escape the next character inside
	// quoted strings (MySQL/MariaDB default; wrong for PostgreSQL).
	backslashEscapes bool
	// execComments treats MySQL executable comments /*!...*/ and MariaDB's own
	// /*M!...*/ marker as real SQL: the server executes their content, so the
	// linter must scan it. MySQL does not understand /*M!, so on a MySQL
	// server that block is dead, inert comment text -- but scanning it anyway
	// costs nothing and stays on the same side of the "never hide a hazard"
	// rule execComments already follows for /*!NNNNN, which is scanned on
	// every dialect without checking whether the server's own version would
	// actually run it.
	execComments bool
	// dollarQuotes recognizes $tag$...$tag$ string bodies (PostgreSQL), and
	// dollarTags is the rule their tags follow, the ClickHouse heredoc rule
	// for a dialect whose descriptor states it
	// (descriptor.Lexical.HeredocDollarTags) and the PostgreSQL rule
	// otherwise, as the migrator's lexer reads them.
	dollarQuotes bool
	dollarTags   lexer.DollarTagRule
	// dollarParameters reads a dollar sign followed by a digit as a
	// positional parameter that ends with its digits, for a dialect whose
	// descriptor states it (descriptor.Lexical.DollarParameters), as the
	// migrator's lexer reads it, so `$1$b$;$b$` holds a string with the
	// semicolon inside it.
	dollarParameters bool
	// nestedComments lets block comments nest (PostgreSQL).
	nestedComments bool
	// escapeStrings reads E'...' as one string in which a backslash escapes
	// the next character, for a dialect whose descriptor states it
	// (descriptor.Lexical.EscapeStrings), the field the migrator's lexer
	// reads too. Read as a word E and a standard string, E'a\';COMMIT;'
	// ends at the escaped quote, and the COMMIT inside it splits off as a
	// statement the server never runs.
	escapeStrings bool
	// yql reads the text with the YQL lexer of internal/lexer instead of
	// this file's scanner (YDB). YQL's strings, names and comments share
	// little with the other dialects -- a double-quoted "x" is a string,
	// backslashes escape in both quote styles, @@...@@ is a string, $x is a
	// name -- and the lexer that splits a YDB migration for the migrator
	// already reads them, so the linter reads what the migrator runs rather
	// than keeping a second YQL scanner.
	yql bool
	// lexed reads the text with the shared lexer and the dialect's lexical
	// facts instead of this file's scanner (ClickHouse), as the migrator's
	// splitter reads it. ClickHouse nests block comments, ends a line comment
	// only at a line feed, and reads typographic quotes and heredocs, and a
	// scanner that reads any of them otherwise reads text inside a comment as
	// a statement, or a statement as a comment: measured on 26.11 and 24.10,
	// `SELECT 1 /* /* */ , 2 */` returns one column.
	lexed bool
	// batchSeparator is the word that ends a batch on a line of its own, such
	// as SQL Server's GO (descriptor.Scripts.BatchSeparator), or "" for a
	// dialect whose scripts have none. It ends the statement before it as a
	// semicolon does, and the line it stands on belongs to no statement.
	batchSeparator string
	// transactSQL selects the shared T-SQL reader for statement boundaries
	// and the dialect lexer for bracketed names and nested comments.
	transactSQL bool
}

// ForDialect maps a lint target dialect to its lexing behavior. An empty
// or unknown dialect gets a hybrid whose overriding goal is to never HIDE a
// hazard: every lexing rule it omits is one that could swallow a statement in
// one of the supported dialects. It recognizes strings and PostgreSQL
// dollar-quoted bodies (so literal / function-body content is not mis-scanned
// as code), and it scans the content of MySQL executable comments (which only
// makes more visible), but it deliberately omits:
//
//   - backslash escapes — a trailing backslash in a standard-conforming
//     PostgreSQL literal would hide everything after it;
//   - MySQL '#' line comments — '#' is a PostgreSQL operator (bitwise XOR,
//     and the ubiquitous jsonb '#>' / '#>>'), so treating it as a comment
//     would eat the rest of the line including its ';' and hide a following
//     DROP TABLE;
//   - nested block comments — PostgreSQL nests them but MySQL/MariaDB do
//     not, so a '*/' must always close a comment; otherwise
//     "/* a /* b */ DROP TABLE t;" would keep scanning for a second '*/'
//     and swallow the DROP that MySQL would actually execute.
//
// The dialect-specific behaviors (MySQL '#' comments, PostgreSQL nested
// comments) require an explicit --dialect.
//
// The mode is the one the dialect's descriptor states as its lint scanner.
func ForDialect(dialect string) Mode {
	described, _ := platform.Lookup(dialect)
	mode := Mode{
		dialect:          dialect,
		batchSeparator:   described.Scripts.BatchSeparator,
		transactSQL:      sqlserverbatch.Reads(dialect),
		escapeStrings:    described.Lexical.EscapeStrings,
		dollarTags:       dialectlexer.DollarTags(described.Lexical),
		dollarParameters: described.Lexical.DollarParameters,
	}
	switch described.Lint.Scanner {
	case "hash":
		mode.hashComments, mode.backslashEscapes, mode.execComments = true, true, true
	case "dollar":
		mode.dollarQuotes, mode.nestedComments = true, true
	case "yql":
		mode.yql = true
	case "lexer":
		mode.lexed = true
	default:
		mode.execComments, mode.dollarQuotes = true, true
	}
	return mode
}

// separates reports whether tok is the mode's batch separator standing alone
// on its line of sql, as [sqlbatch.SeparatorAt] reads it for the migrator.
func (m Mode) separates(sql string, tok lintToken) bool {
	if m.batchSeparator == "" || tok.kind != tokWord || !strings.EqualFold(tok.text, m.batchSeparator) {
		return false
	}
	_, ok := sqlbatch.SeparatorAt(sql, tok.start, tok.end)
	return ok
}

// lintTokenKind classifies scanner tokens.
type lintTokenKind int

const (
	tokWhitespace lintTokenKind = iota
	tokComment
	// tokString is a single-quoted or dollar-quoted literal, kept verbatim.
	tokString
	// tokQuotedIdent is a double-quoted or backtick-quoted identifier (or a
	// MySQL double-quoted string), kept verbatim including the quotes.
	tokQuotedIdent
	tokWord
	tokSemicolon
	tokOp
	// tokBatchEnd is a batch separator on a line of its own, with the rest of
	// its line: the end of a batch, and of the statement in it.
	tokBatchEnd
)

// lintToken is one lexical token of a migration file.
type lintToken struct {
	kind lintTokenKind
	text string
	// start/end are byte offsets into the scanned input.
	start int
	end   int
	// line is the 1-based line the token starts on.
	line int
}

// scanSQL tokenizes SQL under the given dialect mode. It never fails: an
// unterminated string or comment consumes the rest of the input.
func scanSQL(input string, mode Mode) []lintToken {
	if mode.yql {
		return scanDialect(input, mode.dialect, yqlTokenKind)
	}
	if mode.transactSQL {
		return scanDialect(input, mode.dialect, transactSQLTokenKind)
	}
	if mode.lexed {
		return scanDialect(input, mode.dialect, lexedTokenKind)
	}
	var toks []lintToken
	n := len(input)
	i := 0
	if strings.HasPrefix(input, "\uFEFF") {
		i = len("\uFEFF") // a UTF-8 BOM must not become part of the first word
	}
	line := 1
	execDepth := 0
	quotes := lexer.NewDollarQuotes(mode.dollarTags, input)
	for i < n {
		start := i
		startLine := line
		var kind lintTokenKind
		kind, i, execDepth = nextLintToken(input, i, mode, quotes, execDepth)
		toks = append(toks, lintToken{kind: kind, text: input[start:i], start: start, end: i, line: startLine})
		line += strings.Count(input[start:i], "\n")
	}
	return toks
}

// nextLintToken scans one token starting at input[i] and returns its kind,
// the offset past its end, and the updated executable-comment depth.
func nextLintToken(input string, i int, mode Mode, quotes *lexer.DollarQuotes, execDepth int) (kind lintTokenKind, end, depth int) {
	c := input[i]
	switch {
	case isSpaceByte(c):
		return tokWhitespace, whitespaceEnd(input, i), execDepth
	case mode.escapeStrings && (c == 'E' || c == 'e') && i+1 < len(input) && input[i+1] == '\'':
		return tokString, quotedEnd(input, i+2, '\'', true), execDepth
	case mode.escapeStrings && c >= '0' && c <= '9':
		return tokWord, numberEnd(input, i), execDepth
	case isWordByte(c):
		return tokWord, wordEnd(input, i), execDepth
	case c == '\'':
		return tokString, quotedEnd(input, i+1, '\'', mode.backslashEscapes), execDepth
	case c == '"':
		return tokQuotedIdent, quotedEnd(input, i+1, '"', mode.backslashEscapes), execDepth
	case c == '`':
		return tokQuotedIdent, quotedEnd(input, i+1, '`', false), execDepth
	case c == ';':
		return tokSemicolon, i + 1, execDepth
	default:
		return nextPunctToken(input, i, mode, quotes, execDepth)
	}
}

// nextPunctToken handles the punctuation-led tokens: comment forms, dollar
// quotes and bare operator characters.
func nextPunctToken(input string, i int, mode Mode, quotes *lexer.DollarQuotes, execDepth int) (kind lintTokenKind, end, depth int) {
	n := len(input)
	c := input[i]
	switch {
	case c == '-' && i+1 < n && input[i+1] == '-':
		return tokComment, lineCommentEnd(input, i+2), execDepth
	case c == '#' && mode.hashComments:
		return tokComment, lineCommentEnd(input, i+1), execDepth
	case c == '/' && i+1 < n && input[i+1] == '*':
		end, opensExec := blockCommentOpen(input, i, mode)
		if opensExec {
			return tokComment, end, execDepth + 1
		}
		return tokComment, end, execDepth
	case c == '*' && execDepth > 0 && i+1 < n && input[i+1] == '/':
		return tokComment, i + 2, execDepth - 1
	case c == '$':
		kind, end := dollarToken(input, i, mode, quotes)
		return kind, end, execDepth
	default:
		return tokOp, i + 1, execDepth
	}
}

// dollarToken reads the token a dollar sign starts: a positional parameter
// where the engine has them, which ends with its digits, a dollar quote where
// the engine has them, a name when the bytes after a sign that opens no string
// continue one, as the migrator's lexer reads `$1$b$x$b$`, or the sign alone.
func dollarToken(input string, i int, mode Mode, quotes *lexer.DollarQuotes) (lintTokenKind, int) {
	if end := lexer.ParameterEnd(input, i); mode.dollarParameters && end > i {
		return tokWord, end
	}
	if !mode.dollarQuotes {
		return tokOp, i + 1
	}
	if end, ok := quotes.End(i); ok {
		return tokString, end
	}
	if end := lexer.NameEnd(input, i+1); end > i+1 {
		return tokWord, end
	}
	return tokOp, i + 1
}

func isSpaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

// isWordByte reports whether a byte continues a bare word. Bytes >= 0x80 are
// UTF-8 continuation or lead bytes, so non-ASCII identifiers stay one word.
func isWordByte(c byte) bool {
	return c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80
}

func whitespaceEnd(input string, i int) int {
	for i < len(input) && isSpaceByte(input[i]) {
		i++
	}
	return i
}

// wordEnd is where the bare word that starts at input[i] ends. A word that
// starts with a digit runs through letters too, so 1abc is one word. A dollar
// sign continues a word only after a byte that begins a name
// ([lexer.NameStart]), so `a$b$` and `1a$b$` are words whole, and a dollar
// sign right after the digits of `1$a$` can open a string, as the migrator's
// lexer reads them.
func wordEnd(input string, i int) int {
	for i < len(input) && isWordByte(input[i]) {
		if lexer.NameStart(input[i]) {
			return lexer.NameEnd(input, i)
		}
		i++
	}
	return i
}

// numberEnd is where a word that starts with a digit ends on an engine with
// escape strings. The migrator's lexer reads a run of digits as a token of its
// own, so an E' right after the digits opens an escape string rather than
// continuing the word: 1E'a\'b' is the number 1 and the string E'a\'b'. Read as
// one word 1E, the string ended at the escaped quote and a semicolon inside it
// ended the statement.
func numberEnd(input string, i int) int {
	j := i
	for j < len(input) && input[j] >= '0' && input[j] <= '9' {
		j++
	}
	if j+1 < len(input) && (input[j] == 'E' || input[j] == 'e') && input[j+1] == '\'' {
		return j
	}
	return wordEnd(input, i)
}

func lineCommentEnd(input string, i int) int {
	for i < len(input) && input[i] != '\n' {
		i++
	}
	return i
}

// blockCommentOpen scans a block comment opened at input[i] == '/' (with
// input[i+1] == '*' already confirmed by the caller) and reports where it
// ends and whether it opened as an executable-comment marker rather than an
// ordinary comment: MariaDB's /*M!NNNNN or the /*!NNNNN form MySQL and
// MariaDB share. Neither marker is recognized unless mode.execComments is set.
func blockCommentOpen(input string, i int, mode Mode) (end int, opensExec bool) {
	if mode.execComments && isMariaDBExecMarker(input, i) {
		// The /*M!NNNNN marker is comment syntax, but MariaDB executes its
		// content; scan it as code until the */.
		return execCommentMarkerEnd(input, i+4), true
	}
	if mode.execComments && i+2 < len(input) && input[i+2] == '!' {
		// The /*!NNNNN marker is comment syntax, but its content is SQL the
		// MySQL family executes; scan it as code until the */.
		return execCommentMarkerEnd(input, i+3), true
	}
	return blockCommentEnd(input, i+2, mode.nestedComments), false
}

// isMariaDBExecMarker reports whether input[i:] opens a MariaDB executable
// comment, /*M!NNNNN with M matched case-insensitively, exactly as MariaDB
// itself matches it.
func isMariaDBExecMarker(input string, i int) bool {
	return i+3 < len(input) &&
		(input[i+2] == 'M' || input[i+2] == 'm') &&
		input[i+3] == '!'
}

// execCommentMarkerEnd consumes the optional version digits of a /*!NNNNN or
// /*M!NNNNN executable-comment marker.
func execCommentMarkerEnd(input string, i int) int {
	for i < len(input) && input[i] >= '0' && input[i] <= '9' {
		i++
	}
	return i
}

func blockCommentEnd(input string, i int, nested bool) int {
	depth := 1
	n := len(input)
	for i < n {
		switch {
		case nested && input[i] == '/' && i+1 < n && input[i+1] == '*':
			depth++
			i += 2
		case input[i] == '*' && i+1 < n && input[i+1] == '/':
			i += 2
			depth--
			if depth == 0 {
				return i
			}
		default:
			i++
		}
	}
	return i
}

// quotedEnd scans a quoted region opened before input[i] until its closing
// quote, honoring doubled-quote escapes (two consecutive quote characters
// stay inside the region) and, when enabled, backslash escapes.
func quotedEnd(input string, i int, quote byte, backslashEscapes bool) int {
	n := len(input)
	for i < n {
		switch {
		case backslashEscapes && input[i] == '\\' && i+1 < n:
			i += 2
		case input[i] == quote:
			if i+1 < n && input[i+1] == quote {
				i += 2 // doubled quote stays inside the region
				continue
			}
			return i + 1
		default:
			i++
		}
	}
	return i
}

// scanDialect maps the dialect lexer's tokens onto the kinds the rules read,
// retaining the original byte offsets and line numbers.
func scanDialect(input, dialect string, kind func(lexer.Token) lintTokenKind) []lintToken {
	start := 0
	if strings.HasPrefix(input, "\uFEFF") {
		start = len("\uFEFF") // a UTF-8 BOM must not become part of the first word
	}
	lexr := lexer.NewLexerWithOptions(input[start:], dialectlexer.Options(dialect))
	var toks []lintToken
	line := 1
	for {
		token := lexr.NextToken()
		if token.Type == lexer.TokenEOF {
			return toks
		}
		begin, end := start+token.Start, start+token.End
		toks = append(toks, lintToken{kind: kind(token), text: input[begin:end], start: begin, end: end, line: line})
		line += strings.Count(input[begin:end], "\n")
	}
}

// lexedTokenKind is the scanner kind of one token of the shared lexer read
// with a dialect's lexical facts. A name in backticks, double quotes or
// typographic double quotes is a quoted identifier, the last two of which the
// lexer reads as strings and identifiers; every other identifier is a word.
func lexedTokenKind(token lexer.Token) lintTokenKind {
	switch token.Type {
	case lexer.TokenWhitespace:
		return tokWhitespace
	case lexer.TokenComment:
		return tokComment
	case lexer.TokenString:
		if strings.HasPrefix(token.Value, `"`) || strings.HasPrefix(token.Value, "\u201c") {
			return tokQuotedIdent
		}
		return tokString
	case lexer.TokenSemicolon:
		return tokSemicolon
	case lexer.TokenIdentifier:
		if strings.HasPrefix(token.Value, "`") || strings.HasPrefix(token.Value, "\u201c") {
			return tokQuotedIdent
		}
		return tokWord
	default:
		return tokOp
	}
}

// yqlTokenKind is the scanner kind of one YQL lexer token. A backticked name
// is a quoted identifier; every other identifier is a word. A translation
// setting such as --!syntax_v1 is a comment: it starts no statement.
func yqlTokenKind(token lexer.Token) lintTokenKind {
	switch token.Type {
	case lexer.TokenWhitespace:
		return tokWhitespace
	case lexer.TokenComment, lexer.TokenUnknown:
		return tokComment
	case lexer.TokenString:
		return tokString
	case lexer.TokenSemicolon:
		return tokSemicolon
	case lexer.TokenIdentifier:
		if strings.HasPrefix(token.Value, "`") {
			return tokQuotedIdent
		}
		return tokWord
	default:
		return tokOp
	}
}
