// Package lintscan is the statement scanner of migration lint: where a
// statement ends, what is a comment, and the word forms rules read, for each
// built-in dialect. The built-in owners register it as their dialect's
// [ptah.run/core/lintext.Splitter], and the lint host splits with its
// dialect-blind mode a run that names no target.
//
// It reads text with the shared lexer under the dialect's lexical facts, as
// the statement splitter of core/sqlutil does, so lint judges the statements
// `ptah migrations up` sends.
package lintscan

import (
	"slices"
	"strings"

	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlbatch"
	"ptah.run/internal/sqlserverbatch"
)

// Mode is how the scanner reads one dialect's text; [ForDialect] builds it.
type Mode struct {
	// dialect is the target, carried so the statement splitter can read a
	// compound routine body the way the dialect writes one. Empty is a target
	// nobody named, which recognizes only the dialect-blind form.
	dialect string
	// lexical are the rules the shared lexer reads the text by.
	lexical lexer.Options
	// executableComments reads the text of MySQL's /*!...*/ and MariaDB's
	// /*M!...*/ comments as code. Both markers count on both engines, and the
	// version after a marker does not matter: which of them the server runs
	// depends on the server, and a hazard inside one must not be hidden from a
	// server that runs it.
	executableComments bool
	// scripts is what the dialect's scripts may hold beside statements: a
	// batch separator, such as SQL Server's GO, and a terminator line, such as
	// SQL*Plus's slash. Each ends the statement before it as a semicolon does,
	// and the line it stands on belongs to no statement.
	scripts descriptor.Scripts
	// transactSQL selects the shared T-SQL reader for statement boundaries.
	transactSQL bool
	// spellings are the words that spell a statement another way.
	spellings spellings
	// doLanguage is the language of a DO block that names none, and empty for a
	// dialect without DO blocks ([Mode.Carries]).
	doLanguage string
	// carriers are the dialect's statements that run another they hold
	// ([descriptor.StatementForms.Carriers]).
	carriers []string
}

// ForDialect maps a lint target dialect to the way its text is read: by the
// rules its descriptor states, which the migrator's splitter reads too.
//
// An empty or unknown dialect gets a hybrid whose overriding goal is to never
// HIDE a hazard: every lexing rule it omits is one that could swallow a
// statement in one of the supported dialects. It recognizes strings and
// PostgreSQL dollar-quoted bodies (so literal and function-body content is not
// mis-scanned as code), it ends a line comment at a carriage return as well as
// at a line feed, and it scans the content of MySQL executable comments (which
// only makes more visible), but it deliberately omits:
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
//     and swallow the DROP that MySQL would actually execute;
//   - bracketed names — a square bracket opens an array subscript on
//     PostgreSQL.
//
// It also takes every spelling of a statement any dialect has
// ([spellings]), so MySQL's DROP TABLES is a DROP TABLE, and reads what a
// statement of any of them runs beside its own words ([Mode.Carries]).
//
// "--" always opens a comment in the hybrid, where MySQL needs white space
// after it. An apostrophe in the text of a comment written without the space
// would otherwise open a string. That rule, like the ones above, needs an
// explicit --dialect.
func ForDialect(dialect string) Mode {
	described, _ := platform.Lookup(dialect)
	lexical := dialectlexer.Options(dialect)
	// Options states the comment markers of a dialect it knows, an empty list
	// included, and leaves them undeclared for any other name.
	hybrid := lexical.Scanner == nil && !lexical.LineCommentsDeclared
	if hybrid {
		lexical = lexer.Options{
			StandardStrings:            true,
			LineCommentsDeclared:       true,
			LiteralBacktickBackslashes: true,
			DigitLeadingNames:          true,
			NonASCIINames:              true,
		}
	}
	spelled, doLanguage := spellingsByDialect.Get(dialect), described.Grammar.Routines.DefaultDoBlockLanguage
	carriers := described.Grammar.Forms.Carriers
	if hybrid {
		spelled, doLanguage, carriers = everySpelling.Get(), descriptor.DoBlocksPLpgSQL, descriptor.Carriers()
	}
	return Mode{
		spellings:          spelled,
		doLanguage:         doLanguage,
		carriers:           carriers,
		dialect:            dialect,
		lexical:            lexical,
		executableComments: hybrid || lexical.ExecutableComments != lexer.ExecutableCommentsNone,
		scripts:            described.Scripts,
		transactSQL:        sqlserverbatch.Reads(dialect),
	}
}

// LiteralBackslashes returns the mode of a session that reads a backslash in a
// string as the character: a MySQL or MariaDB session whose sql_mode names
// NO_BACKSLASH_ESCAPES. ok is false for a dialect without such a session.
func (m Mode) LiteralBackslashes() (mode Mode, ok bool) {
	caps := capability.ForDialect(m.dialect)
	if !caps.Established(capability.NoBackslashEscapes) {
		return m, false
	}
	m.lexical = dialectlexer.ForSession(m.dialect, caps.With(capability.NoBackslashEscapes, true))
	return m, true
}

// ReadsAsOne reports whether sql is one statement in the mode and closes every
// quote it opens. Text a session's splitter cut is one in the mode of that
// session.
func (m Mode) ReadsAsOne(sql string) bool {
	return len(Split(sql, m)) == 1 && !slices.ContainsFunc(scanSQL(sql, m), func(tok lintToken) bool {
		quoted := tok.kind == tokString || tok.kind == tokQuotedIdent
		return quoted && strings.Count(tok.text, tok.text[:1])%2 != 0
	})
}

// Reread returns statement as a session reads it whose strings hold no escapes
// ([Mode.LiteralBackslashes]), where that reading differs: under it the string
// in `COMMENT = 'x\', DROP COLUMN a` ends at its second quote. The text does not
// say which session runs it. ok is false where both sessions read the same
// words, and where the text is not one whole statement in such a session, which
// then refuses it.
func (m Mode) Reread(statement lintext.Statement) (reread lintext.Statement, ok bool) {
	if !strings.Contains(statement.SQL, `\`) {
		return lintext.Statement{}, false
	}
	session, ok := m.LiteralBackslashes()
	if !ok || !session.ReadsAsOne(statement.SQL) {
		return lintext.Statement{}, false
	}
	reread = Split(statement.SQL, session)[0]
	return reread, !slices.Equal(reread.Words, statement.Words)
}

// separates reports whether tok is the mode's batch separator standing alone
// on its line of sql, as [sqlbatch.SeparatorAt] reads it for the migrator.
func (m Mode) separates(sql string, tok lintToken) bool {
	separator := m.scripts.BatchSeparator
	if separator == "" || tok.kind != tokWord || !strings.EqualFold(tok.text, separator) {
		return false
	}
	_, ok := sqlbatch.SeparatorAt(sql, tok.start, tok.end)
	return ok
}

// terminates reports whether tok opens the mode's terminator line, as
// [sqlbatch.TerminatorLineAt] reads it for the migrator.
func (m Mode) terminates(sql string, tok lintToken) bool {
	line := m.scripts.TerminatorLine
	return line != "" && !tok.trivia() && sqlbatch.TerminatorLineAt(sql, tok.start, line)
}

// lintTokenKind classifies scanner tokens.
type lintTokenKind int

const (
	tokWhitespace lintTokenKind = iota
	tokComment
	// tokString is a single-quoted or dollar-quoted literal, kept verbatim.
	tokString
	// tokQuotedIdent is a double-quoted, backtick-quoted or bracketed
	// identifier (or a MySQL double-quoted string), kept verbatim including
	// the quotes.
	tokQuotedIdent
	tokWord
	tokSemicolon
	tokOp
	// tokBatchEnd is a batch separator on a line of its own, with the rest of
	// its line: the end of a batch, and of the statement in it.
	tokBatchEnd
	// tokMarkerOpen and tokMarkerClose are the markers of an executable
	// comment, whose text is code.
	tokMarkerOpen
	tokMarkerClose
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
	// embedded marks a token of an executable comment's text, which the
	// migrator's splitter reads as part of one opaque token.
	embedded bool
}

// trivia reports a token that starts no statement and adds no word to one.
func (t lintToken) trivia() bool {
	switch t.kind {
	case tokWhitespace, tokComment, tokMarkerOpen, tokMarkerClose:
		return true
	default:
		return false
	}
}

// scanSQL tokenizes SQL under the given dialect mode. It never fails: an
// unterminated string or comment consumes the rest of the input.
func scanSQL(input string, mode Mode) []lintToken {
	s := scan{input: input, mode: mode, line: 1}
	if strings.HasPrefix(input, "\uFEFF") {
		s.offset = len("\uFEFF") // a UTF-8 BOM must not become part of the first word
	}
	s.read(lexer.NewLexerWithOptions(input[s.offset:], mode.lexical))
	return s.toks
}

// scanAfter tokenizes the rest of input from start, which stands on line, as
// text after the head of the input.
func scanAfter(input string, start, line int, mode Mode) []lintToken {
	s := scan{input: input, mode: mode, line: line}
	s.read(lexer.NewLexerWithOptions(input, mode.lexical).Range(start, len(input)))
	return s.toks
}

// scan turns the shared lexer's tokens into the kinds the splitter reads,
// with their offsets and lines in the whole input.
type scan struct {
	input string
	mode  Mode
	// offset is where the lexer's text starts in the input.
	offset int
	line   int
	toks   []lintToken
	// embedded records that the tokens read next are an executable comment's
	// text.
	embedded bool
	// open counts the executable comments whose text holds a comment that the
	// lexer ended with it: the server ends the inner comment there, and the
	// executable one at the next marker.
	open int
}

// read appends the tokens lexr has left.
func (s *scan) read(lexr *lexer.Lexer) {
	for {
		token := lexr.NextToken()
		if token.Type == lexer.TokenEOF {
			return
		}
		if marker := s.mode.markerLength(token.Value); marker > 0 {
			s.readExecutable(lexr, token, marker)
			continue
		}
		if s.embedded && strings.HasPrefix(token.Value, "/*") && !lexer.BlockCommentClosed(token.Value, s.mode.lexical) {
			s.open++
		}
		s.add(s.mode.tokenKind(token), token.Start, token.End)
		s.closeOpen()
	}
}

// readExecutable appends the text of an executable comment as code, between
// its markers. The text ends where the lexer ends the comment, so a quote left
// open inside it takes in nothing after it.
func (s *scan) readExecutable(lexr *lexer.Lexer, comment lexer.Token, marker int) {
	outer := s.embedded
	defer func() { s.embedded = outer }()
	s.embedded = false
	s.add(tokMarkerOpen, comment.Start, comment.Start+marker)
	end := comment.End
	if len(comment.Value) >= marker+len("*/") && strings.HasSuffix(comment.Value, "*/") {
		end -= len("*/")
	}
	inner := s.open
	s.embedded = true
	s.read(lexr.Range(comment.Start+marker, end))
	s.embedded = false
	if end == comment.End {
		return
	}
	kind := tokMarkerClose
	if s.open > inner {
		kind = tokComment
	}
	s.add(kind, end, comment.End)
}

// closeOpen reads an asterisk and a slash that stand side by side, the last
// two tokens, as the marker that closes an executable comment still open.
func (s *scan) closeOpen() {
	last := len(s.toks) - 1
	if s.open == 0 || last < 1 {
		return
	}
	star, slash := s.toks[last-1], s.toks[last]
	if star.kind != tokOp || star.text != "*" || slash.kind != tokOp || slash.text != "/" || star.end != slash.start {
		return
	}
	s.open--
	star.kind, star.text, star.end = tokMarkerClose, s.input[star.start:slash.end], slash.end
	s.toks = append(s.toks[:last-1], star)
}

// add appends one token of the lexer's text from start to end.
func (s *scan) add(kind lintTokenKind, start, end int) {
	start, end = s.offset+start, s.offset+end
	text := s.input[start:end]
	s.toks = append(s.toks, lintToken{kind: kind, text: text, start: start, end: end, line: s.line, embedded: s.embedded})
	s.line += strings.Count(text, "\n")
}

// markerLength is the length of the marker that opens an executable comment,
// its version digits included, or 0 where text is no such comment in the mode:
// /*!NNNNN, which MySQL and MariaDB share, or MariaDB's own /*M!NNNNN, whose M
// is read in either case.
func (m Mode) markerLength(text string) int {
	if !m.executableComments {
		return 0
	}
	length := 0
	switch {
	case strings.HasPrefix(text, "/*!"):
		length = len("/*!")
	case strings.HasPrefix(text, "/*M!"), strings.HasPrefix(text, "/*m!"):
		length = len("/*M!")
	default:
		return 0
	}
	for length < len(text) && text[length] >= '0' && text[length] <= '9' {
		length++
	}
	return length
}

// tokenKind is the scanner kind of one token of the shared lexer. A name in
// backticks, double quotes, square brackets or typographic double quotes is a
// quoted identifier, though the lexer reads a double-quoted one as a string;
// every other identifier is a word, a number among them. Text the lexer could
// not read stays a token, so an incomplete parse cannot look like an empty
// file.
//
// An engine may bring its own lexer. A double-quoted text is a string there, as
// in YQL, and what it reports as unknown is a setting such as --!syntax_v1,
// which starts no statement.
func (m Mode) tokenKind(token lexer.Token) lintTokenKind {
	own := m.lexical.Scanner != nil
	switch token.Type {
	case lexer.TokenWhitespace:
		return tokWhitespace
	case lexer.TokenComment:
		return tokComment
	case lexer.TokenSemicolon:
		return tokSemicolon
	case lexer.TokenString:
		if !own && opensWith(token.Value, `"`, "\u201c") {
			return tokQuotedIdent
		}
		return tokString
	case lexer.TokenIdentifier:
		if opensWith(token.Value, "`", `"`, "[", "\u201c") {
			return tokQuotedIdent
		}
		return tokWord
	case lexer.TokenUnknown:
		if own {
			return tokComment
		}
		return tokOp
	default:
		return tokOp
	}
}

// opensWith reports whether text starts with one of quotes.
func opensWith(text string, quotes ...string) bool {
	for _, quote := range quotes {
		if strings.HasPrefix(text, quote) {
			return true
		}
	}
	return false
}
