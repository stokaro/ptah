package lexer

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"ptah.run/sqlsyntax/pgsyntax"
)

// TokenType represents the type of SQL token
type TokenType int

const (
	TokenUnknown TokenType = iota
	TokenString
	TokenComment
	TokenSemicolon
	TokenWhitespace
	TokenIdentifier
	TokenOperator
	TokenEOF
)

func (tt TokenType) String() string {
	switch tt {
	case TokenUnknown:
		return "Unknown"
	case TokenString:
		return "String"
	case TokenComment:
		return "Comment"
	case TokenSemicolon:
		return "Semicolon"
	case TokenWhitespace:
		return "Whitespace"
	case TokenIdentifier:
		return "Identifier"
	case TokenOperator:
		return "Operator"
	case TokenEOF:
		return "EOF"
	default:
		return "Unknown"
	}
}

// Token represents a single SQL token
type Token struct {
	Type  TokenType
	Value string
	Start int
	End   int
}

// MatchOperatorValue reports an operator token whose text is value, its ASCII
// letters compared in either case; see [Token.MatchIdentifierValue].
func (tt *Token) MatchOperatorValue(value string) bool {
	if tt.Type != TokenOperator {
		return false
	}
	return asciiEqualFold(tt.Value, value)
}

// MatchIdentifierValue reports an identifier token whose text is value, its
// ASCII letters compared in either case and every other byte as written, as
// MySQL and MariaDB match a keyword: measured on MySQL 8.4.13 and MariaDB
// 11.8.9, `ſET`, with a long s, is a name there, though Unicode case folding
// reads it as SET.
func (tt *Token) MatchIdentifierValue(value string) bool {
	if tt.Type != TokenIdentifier {
		return false
	}
	return asciiEqualFold(tt.Value, value)
}

// asciiEqualFold reports whether a and b are equal with their ASCII letters
// compared in either case.
func asciiEqualFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for index := range len(a) {
		if asciiLower(a[index]) != asciiLower(b[index]) {
			return false
		}
	}
	return true
}

// asciiLower is b in lower case where it is an ASCII letter.
func asciiLower(b byte) byte {
	if 'A' <= b && b <= 'Z' {
		return b - 'A' + 'a'
	}
	return b
}

// Options configures optional, dialect-sensitive lexer behavior. The zero
// value selects NewLexer's lenient, dialect-neutral defaults.
type Options struct {
	// StandardStrings enables SQL-standard string literal scanning. When set, a
	// doubled quote character ('' inside a '...' literal, or "" inside a "..."
	// literal) is treated as an escaped quote that stays inside the literal
	// rather than terminating it. This is dialect-independent. When unset, the
	// legacy scanning behavior (see scanStringLegacy) is used apart from
	// doubled double quotes, which must stay inside quoted identifiers.
	StandardStrings bool

	// BackslashEscapes treats a backslash as a C-style escape inside string
	// literals: the backslash and the following character are consumed together.
	// This is correct for MySQL, MariaDB, and ClickHouse, but wrong for the
	// PostgreSQL family (standard_conforming_strings, on by default) and SQLite,
	// which treat a backslash as an ordinary character. It is only consulted
	// when StandardStrings is set; the legacy path always processes backslash
	// escapes regardless of this field.
	BackslashEscapes bool

	// PostgreSQLEscapeStrings recognizes the PostgreSQL-family E'...' string
	// prefix. Backslashes escape the following character inside those literals
	// even when BackslashEscapes is false for ordinary standard-conforming
	// strings.
	PostgreSQLEscapeStrings bool

	// PostgreSQLStringConstants reads the two string constant forms
	// PostgreSQL's own scanner reads beyond E'...' and dollar quotes, each as
	// one TokenString because each is one constant to the server:
	//
	//   - a quoted string continued by another: two single-quoted segments
	//     separated only by whitespace that holds at least one newline, where
	//     a -- comment counts as whitespace and a block comment does not
	//     (section 4.1.2.2 of the PostgreSQL manual). A continued segment is
	//     read the way the first one was, so an E'...' string's continuation
	//     keeps its backslash escapes;
	//   - U&'...', a Unicode escape string, with the UESCAPE clause that may
	//     follow it.
	//
	// Two segments on one line stay two tokens, as they are two to the server,
	// which refuses them. [StringValue] reads the text of either form.
	//
	// It is PostgreSQL's rule, not the family's: CockroachDB 26.3, measured,
	// continues a string only across plain whitespace, refuses a -- comment in
	// the gap, and has no U&'...' strings.
	PostgreSQLStringConstants bool

	// RequireWhitespaceAfterDashDash makes -- start a line comment only when
	// the following character is whitespace or a control character. MySQL and
	// MariaDB require this boundary; in other dialects -- always starts a line
	// comment.
	RequireWhitespaceAfterDashDash bool

	// ExecutableComments selects dialect-specific executable block-comment
	// recognition. Recognized comments are emitted as TokenUnknown rather than
	// TokenComment so callers that remove ordinary comments preserve SQL whose
	// contents can change query behavior.
	ExecutableComments ExecutableCommentStyle

	// BracketIdentifiers treats a square-bracket pair as one identifier token.
	// Enable it only for an engine whose grammar quotes a name that way, as
	// SQL Server's and SQLite's do: in dialect-neutral and PostgreSQL-family
	// input, square brackets can instead delimit array syntax.
	BracketIdentifiers bool

	// LineCommentsDeclared says LineComments is the whole list of markers,
	// beside "--", that open a comment running to the end of the line, so the
	// lexer reads each marker listed as a comment wherever it stands and no
	// other text as one. A # that is not listed is an operator character, or
	// the start of a temporary name where DisableHashComments is set.
	// internal/dialectlexer sets it from the descriptor of a dialect it knows.
	// Unset, the markers are not known and a # is read by a heuristic: a
	// comment unless an operator character follows it, as MySQL-style scripts
	// and dialect-neutral input need.
	LineCommentsDeclared bool

	// LineComments are the markers, beside "--", that open a comment running to
	// the end of the line, such as "#" for MySQL and "#" and "//" for
	// ClickHouse. It is read only where LineCommentsDeclared is set. A marker
	// is the whole rule: the text that follows it does not change the reading,
	// so on MySQL `#= banner` and `SELECT 1 #> 2` are comments.
	LineComments []string

	// DisableHashComments preserves leading # characters as part of SQL Server
	// local and global temporary-table identifiers. Where LineCommentsDeclared
	// is unset, hash comments stay enabled for dialect-neutral input.
	DisableHashComments bool

	// NestedBlockComments reads a block comment that holds block comments,
	// each closed by its own */, as one comment, as the PostgreSQL family
	// does. Unset, a comment ends at the first */.
	NestedBlockComments bool

	// AlternativeQuoting reads Oracle's alternative-quoted literals, q'[...]'
	// and nq'[...]', as one TokenString each. The character after the opening
	// quote is the delimiter and the literal ends at its closing form followed
	// by a quote, so an apostrophe inside, as in q'[it's]', stays in the
	// literal. [ { < ( close with their mate and any other character with
	// itself. A space, tab or line break cannot be the delimiter, and text that
	// is not such a literal reads as it always did.
	//
	// internal/dialectlexer sets it for a dialect whose descriptor states
	// alternative quoting, as Oracle's does, so the splitter, the readers and
	// the scans of such a dialect agree with the server about where each
	// literal ends.
	AlternativeQuoting bool

	// NonASCIINames reads every character outside ASCII as a name character,
	// as the PostgreSQL family's scanners do: they read each byte above 0x7F
	// as part of a name. So `x€$a$` is one name there, where the default rules
	// end a name at a character that is not a letter or a digit and read the
	// rest as an operator and a dollar quote. A space outside ASCII, such as
	// U+00A0, is a name character too, and none ends the -- marker
	// [Options.RequireWhitespaceAfterDashDash] reads. MySQL and MariaDB read
	// the same rule under a UTF-8 client character set.
	NonASCIINames bool

	// NameChars lists characters that continue a name after its first
	// character, beside letters, digits, the underscore and the dollar sign,
	// as the number sign does on Oracle: `a#b` is one name there, which
	// Oracle Free 23.26 stores as A#B. A name never starts with one, so a
	// character listed here that stands first is read by the rules for it
	// alone, and Oracle refuses `#a` and `a # b` with ORA-00911 as well.
	NameChars string

	// LineCommentsEndAtLineFeed ends a line comment, a -- comment or one a
	// declared marker opens, at a line feed alone, as MySQL and MariaDB end
	// theirs: a carriage return is part of the comment there, so in
	// "CREATE #\rX\nTRIGGER" the server reads CREATE TRIGGER. Unset, a
	// carriage return ends one too.
	LineCommentsEndAtLineFeed bool

	// LiteralBacktickBackslashes reads a backslash inside a backtick-quoted
	// name as a character, as MySQL and MariaDB read it: `a\` names a table
	// whose name ends in a backslash. Unset, a backslash escapes the character
	// after it there, as ClickHouse reads it.
	LiteralBacktickBackslashes bool

	// DollarNames reads `$` as a name character wherever it stands, as MySQL
	// and MariaDB do: `$`, `$$` and `$a$` are names there, and no dollar
	// sign opens a dollar-quoted string or a parameter. Unset, a dollar sign
	// opens a dollar-quoted string where [Options.DollarTags] reads a tag.
	DollarNames bool

	// RoutineSourceDollarQuotes reads a dollar-quoted string where
	// [Options.DollarNames] reads a name, right after the AS of a CREATE
	// FUNCTION or CREATE PROCEDURE statement that names a LANGUAGE other than
	// SQL: the source of a routine in another language, as in CREATE
	// FUNCTION f() RETURNS INT LANGUAGE JAVASCRIPT DETERMINISTIC AS $$ return
	// 1; $$. MySQL 26.10 stores such a routine with the source between the
	// dollar signs, and MySQL 8.4, which reads a dollar sign as a name
	// character everywhere, refuses the statement. Read as names, the dollar
	// signs leave each semicolon of the source a statement boundary. Anywhere
	// else a dollar sign stays a name character, as in `$a`, which both
	// servers read as a name; both refuse `$$` as a name with Error 1064, so
	// a text that holds one there fails on the server whatever the split.
	RoutineSourceDollarQuotes bool

	// DigitLeadingNames reads a run of digits followed by a name character
	// as one name, as MySQL and MariaDB do: `1other` names a database there.
	// A digit run followed by an exponent, such as 1e5 or 1E-5, stays one
	// number. Unset, the digits are a number and the rest a second token.
	DigitLeadingNames bool

	// DoubleQuotedNames reads "..." as a quoted name in which a doubled quote
	// stands for one quote and a backslash is a character, as MySQL and
	// MariaDB read it under the ANSI_QUOTES sql_mode. Unset, "..." is read as
	// a string under the string rules above.
	DoubleQuotedNames bool

	// DollarParameters reads `$` followed by a digit as a positional
	// parameter, the digits and nothing more, as the PostgreSQL family does:
	// in `$1$a$ ... $a$` the server reads `$1` and then a dollar quote. Unset,
	// `$1$a$` is one name, which it is on MySQL.
	DollarParameters bool

	// DollarTags is how a dollar-quoted string's tag is spelled, and whether
	// a tag that is never closed opens one. The zero value is
	// [PostgreSQLDollarTags]; internal/dialectlexer sets [HeredocDollarTags]
	// for a dialect whose descriptor states it, as ClickHouse's does.
	DollarTags DollarTagRule

	// UnicodeQuotes reads U+2018 as the opening quote of a string literal
	// that ends at the first U+2019, and U+201C as the opening quote of a
	// name that ends at the first U+201D, as ClickHouse reads them: nothing
	// inside escapes the closing quote, so `‘a\’` is the string a\.
	// One that is never closed runs to the end of the text. Unset, both are
	// operator characters.
	UnicodeQuotes bool
	// ControlAndHexEscapes reads a backslash escape in a string as ClickHouse
	// reads it, in place of the C-style set BackslashEscapes reads, when
	// [StringValue] decodes the string: \a \b \e \f \n \r \t \v and \0 name
	// control characters, \x and two hexadecimal digits one byte, and \N
	// nothing; before a quote of any kind, a slash, an equals sign, a
	// backslash or a control byte the backslash drops, and before any other
	// character it stays. A \x without two hexadecimal digits is refused, as
	// the server refuses it or reads a byte that differs by release line. It
	// changes no token boundary: BackslashEscapes decides those.
	ControlAndHexEscapes bool

	// ExtendedNumbers reads a number as ClickHouse's lexer does, to the end
	// of the word it starts: 0x or 0X and hexadecimal digits with a p
	// exponent, 0b or 0B and digits, decimal digits with a fraction and an e
	// exponent whose sign is optional, and an underscore between two digits,
	// so 1e-100, 0x1.8p3, 0b101 and 1_000 are one token each. A word
	// character after the number makes the whole word one name, as 1abc and
	// 0x_20 are names to the server. Unset, digits and dots are a number and
	// the rest of the word a second token, which splits 1e-100 into four.
	ExtendedNumbers bool

	// ByteStringEscapes reads b'...' the way PostgreSQLEscapeStrings reads
	// E'...', a backslash escaping the next character, as CockroachDB reads
	// its byte strings. B'...' is a bit string there, as b'...' and B'...'
	// are on PostgreSQL, and its backslash is a character.
	ByteStringEscapes bool

	// Scanner is a lexer of an engine's own. When it is set, it reads the
	// text in place of every rule the fields above select, which it does not
	// consult, and [StringValue] asks it for the text of a string.
	// internal/dialectlexer sets it for a dialect whose descriptor names such
	// a lexer, from the service internal/lexerext serves for that lexer. Nil
	// reads the text by the shared rules.
	Scanner Scanner
}

// ExecutableCommentStyle selects a database family's executable-comment
// syntax. The zero value treats every block comment as an ordinary comment.
type ExecutableCommentStyle uint8

const (
	ExecutableCommentsNone ExecutableCommentStyle = iota
	ExecutableCommentsMySQL
	ExecutableCommentsMariaDB
)

// Lexer tokenizes SQL input
type Lexer struct {
	input string
	pos   int
	start int
	opts  Options
	// own reads the text when opts.Scanner is set, and is nil otherwise.
	own TokenReader
	// quotes reads the dollar-quoted strings of the input under
	// opts.DollarTags.
	quotes DollarQuotes
	// routine follows the statement where opts.RoutineSourceDollarQuotes is
	// set.
	routine routineSource
}

type stringBackslashMode uint8

const (
	stringBackslashLiteral stringBackslashMode = iota
	stringBackslashEscape
)

// NewLexer creates a new SQL lexer with lenient dialect-neutral behavior.
//
// The default scanning rules are intentionally lenient and dialect-blind. For
// dialect-correct string handling (used by statement splitting, where a stray
// semicolon leaking out of a mis-lexed literal can inject an extra statement),
// use NewLexerWithOptions with StandardStrings enabled.
func NewLexer(input string) *Lexer {
	return NewLexerWithOptions(input, Options{})
}

// NewLexerWithOptions creates a new SQL lexer with explicit scanning options.
// NewLexerWithOptions(input, Options{}) is identical to NewLexer(input).
func NewLexerWithOptions(input string, opts Options) *Lexer {
	l := &Lexer{
		input: input,
		pos:   0,
		start: 0,
		opts:  opts,
	}
	l.quotes = DollarQuotes{rule: opts.DollarTags, text: input}
	if opts.Scanner != nil {
		l.own = opts.Scanner.Scan(input, 0, true)
	}
	return l
}

// Range returns a lexer over the input between start and end, with this
// lexer's options. Its tokens report positions in the whole input, so a
// reader can scan text inside one token, such as the body of an executable
// comment, and still name positions in the document. The range is read as
// text after the head of the input, so a [Scanner] reads no setting there
// that only the head of a text may carry, and in the statement this lexer
// stands in, so a routine's source after the range is read as it is here.
func (l *Lexer) Range(start, end int) *Lexer {
	ranged := &Lexer{input: l.input[:end], pos: start, start: start, opts: l.opts, routine: l.routine}
	ranged.quotes = DollarQuotes{rule: l.opts.DollarTags, text: ranged.input}
	if l.opts.Scanner != nil {
		ranged.own = l.opts.Scanner.Scan(ranged.input, start, false)
	}
	return ranged
}

// eof is what peek, peekNext, peekAfterNext and advance return past the end
// of the input. No input holds it, so a zero byte in the text is read as a
// character, and the server it is sent to decides what it means. If the end
// were 0, a zero byte would end the input: a splitter would drop every
// statement after it without a word, and `ptah migrations up` would record the
// version as applied.
const eof rune = -1

// peek returns the character at the current position without advancing
func (l *Lexer) peek() rune {
	if l.pos >= len(l.input) {
		return eof
	}
	ch, _ := utf8.DecodeRuneInString(l.input[l.pos:])
	return ch
}

// peekNext returns the character at the next position without advancing
func (l *Lexer) peekNext() rune {
	if l.pos >= len(l.input) {
		return eof
	}
	_, size := utf8.DecodeRuneInString(l.input[l.pos:])
	next := l.pos + size
	if next >= len(l.input) {
		return eof
	}
	ch, _ := utf8.DecodeRuneInString(l.input[next:])
	return ch
}

// peekAfterNext returns the rune after peekNext without advancing.
func (l *Lexer) peekAfterNext() rune {
	if l.pos >= len(l.input) {
		return eof
	}
	_, size := utf8.DecodeRuneInString(l.input[l.pos:])
	next := l.pos + size
	if next >= len(l.input) {
		return eof
	}
	_, nextSize := utf8.DecodeRuneInString(l.input[next:])
	afterNext := next + nextSize
	if afterNext >= len(l.input) {
		return eof
	}
	ch, _ := utf8.DecodeRuneInString(l.input[afterNext:])
	return ch
}

// advance moves to the next character and returns it
func (l *Lexer) advance() rune {
	if l.pos >= len(l.input) {
		return eof
	}
	ch, size := utf8.DecodeRuneInString(l.input[l.pos:])
	l.pos += size
	return ch
}

// emit creates a token with the current accumulated text
func (l *Lexer) emit(tokenType TokenType) Token {
	token := Token{
		Type:  tokenType,
		Value: l.input[l.start:l.pos],
		Start: l.start,
		End:   l.pos,
	}
	l.start = l.pos
	return token
}

// NextToken returns the next token from the input
func (l *Lexer) NextToken() Token {
	if l.own != nil {
		return l.own.NextToken()
	}
	token := l.nextSQLToken()
	if l.opts.RoutineSourceDollarQuotes {
		l.routine.observe(token)
	}
	return token
}

// nextSQLToken is NextToken by the shared rules, for every lexer without an
// [Options.Scanner].
func (l *Lexer) nextSQLToken() Token {
	for {
		ch := l.peek()

		if ch == eof {
			return l.emit(TokenEOF)
		}
		if token, ok := l.scanSpecialToken(ch); ok {
			return token
		}

		switch {
		case l.opts.NonASCIINames && ch >= utf8.RuneSelf:
			return l.scanIdentifier()
		case unicode.IsSpace(ch):
			return l.scanWhitespace()
		case l.isPostgreSQLEscapeString(ch):
			return l.scanPostgreSQLEscapeString()
		case l.isUnicodeEscapeString(ch):
			return l.scanUnicodeEscapeString()
		case ch == '\'' || ch == '"':
			return l.scanString()
		case ch == '$':
			return l.scanDollar()
		case ch == '-' && l.peekNext() == '-' && l.isDashDashComment():
			return l.scanLineComment()
		case ch == '/' && l.peekNext() == '*':
			if l.isExecutableBlockComment() {
				return l.scanBlockToken(TokenUnknown)
			}
			return l.scanBlockComment()
		case isIdentifierStart(ch):
			return l.scanIdentifier()
		case unicode.IsDigit(ch):
			return l.scanNumber()
		default:
			return l.scanOperator()
		}
	}
}

func (l *Lexer) scanSpecialToken(ch rune) (Token, bool) {
	switch {
	case ch == ';':
		l.advance()
		return l.emit(TokenSemicolon), true
	case ch == '`':
		return l.scanBacktickedIdentifier(), true
	case ch == '[' && l.opts.BracketIdentifiers:
		return l.scanBracketedIdentifier(), true
	case l.opts.UnicodeQuotes && (ch == leftSingleQuote || ch == leftDoubleQuote):
		return l.scanUnicodeQuote(), true
	case l.opts.LineCommentsDeclared && l.declaredCommentMarkerLen() > 0:
		return l.scanMarkedLineComment(l.declaredCommentMarkerLen()), true
	case ch == '#' && l.opts.DisableHashComments && isTemporaryIdentifierStart(l.peekNext()):
		return l.scanTemporaryIdentifier(), true
	case ch == '#' && !l.opts.LineCommentsDeclared && !l.opts.DisableHashComments && !isHashOperatorContinuation(l.peekNext()):
		return l.scanMarkedLineComment(1), true
	case l.opts.AlternativeQuoting && l.alternativeQuoteIntroducerLength() > 0:
		return l.scanAlternativeQuote(), true
	default:
		return Token{}, false
	}
}

// The quotes [Options.UnicodeQuotes] reads: a left quote opens, and only its
// right mate closes.
const (
	leftSingleQuote  = '\u2018'
	rightSingleQuote = '\u2019'
	leftDoubleQuote  = '\u201c'
	rightDoubleQuote = '\u201d'
)

// scanUnicodeQuote scans a string literal that U+2018 opens or a name that
// U+201C opens, up to and including the right mate of the opening quote, or
// to the end of the text when there is none.
func (l *Lexer) scanUnicodeQuote() Token {
	tokenType, closing := TokenString, rightSingleQuote
	if l.advance() == leftDoubleQuote {
		tokenType, closing = TokenIdentifier, rightDoubleQuote
	}
	for {
		if ch := l.advance(); ch == eof || ch == closing {
			return l.emit(tokenType)
		}
	}
}

func (l *Lexer) scanBracketedIdentifier() Token {
	l.advance()
	for {
		switch l.peek() {
		case eof:
			return l.emit(TokenUnknown)
		case ']':
			l.advance()
			if l.peek() != ']' {
				return l.emit(TokenIdentifier)
			}
			l.advance()
		default:
			l.advance()
		}
	}
}

// scanWhitespace scans whitespace characters. Under
// [Options.NonASCIINames] it stops at a character outside ASCII, a no-break
// space or U+3000 among them, which those servers read as part of a name.
func (l *Lexer) scanWhitespace() Token {
	for ch := l.peek(); unicode.IsSpace(ch) && (!l.opts.NonASCIINames || ch < utf8.RuneSelf); ch = l.peek() {
		l.advance()
	}
	return l.emit(TokenWhitespace)
}

// scanString scans a quoted string literal, dispatching to the SQL-standard
// scanner when opted in and to the legacy scanner otherwise. A double quote
// opens a quoted name instead where [Options.DoubleQuotedNames] is set.
func (l *Lexer) scanString() Token {
	if l.peek() == '"' && l.opts.DoubleQuotedNames {
		return l.scanDoubleQuotedName()
	}
	if l.opts.StandardStrings {
		return l.scanStringStandard()
	}
	return l.scanStringLegacy()
}

// scanStringLegacy scans a quoted string literal using the historical rules.
// It always processes backslash escapes and uses the isStringTerminator
// heuristic. Doubled double quotes stay in one token because the DDL parser
// also consumes double-quoted tokens as SQL identifiers.
func (l *Lexer) scanStringLegacy() Token {
	quote := l.advance() // consume opening quote

	for {
		ch := l.peek()
		if ch == eof {
			// Unterminated string - return what we have
			break
		}

		if ch == quote {
			if quote == '"' && l.peekNext() == quote {
				l.advance()
				l.advance()
				continue
			}
			l.advance() // consume closing quote
			break
		}

		if ch == '\\' {
			if quote == '\'' && l.peekNext() == quote && isStringTerminator(l.peekAfterNext()) {
				l.advance()
				continue
			}
			l.advance() // consume backslash
			if l.peek() != eof {
				l.advance() // consume escaped character
			}
		} else {
			l.advance()
		}
	}

	return l.emit(TokenString)
}

// scanStringStandard scans a quoted string literal using SQL-standard rules.
// A doubled quote character (two single quotes inside a single-quoted literal,
// or two double quotes inside a double-quoted literal) is an escaped quote that
// stays inside the literal; this is dialect-independent. A backslash is a
// C-style escape (consuming the backslash and the following character) only
// when l.opts.BackslashEscapes is set (MySQL/MariaDB/ClickHouse); otherwise it
// is an ordinary literal character (PostgreSQL standard_conforming_strings,
// SQLite). The legacy isStringTerminator heuristic is deliberately not applied
// here - the doubled-quote rule supersedes it.
func (l *Lexer) scanStringStandard() Token {
	mode := stringBackslashLiteral
	if l.opts.BackslashEscapes {
		mode = stringBackslashEscape
	}
	return l.scanStringStandardWithBackslashMode(mode)
}

func (l *Lexer) scanPostgreSQLEscapeString() Token {
	l.advance() // consume E prefix
	return l.scanStringStandardWithBackslashMode(stringBackslashEscape)
}

func (l *Lexer) scanStringStandardWithBackslashMode(mode stringBackslashMode) Token {
	if l.consumeQuoted(mode) == '\'' {
		l.consumeContinuations(mode)
	}
	return l.emit(TokenString)
}

// scanUnicodeEscapeString scans U&'...', its continuations and the UESCAPE
// clause after them. Its backslashes are ordinary characters to the scanner,
// as in a standard string: the escapes are read from the whole constant once
// it is complete, so one may even span two segments.
func (l *Lexer) scanUnicodeEscapeString() Token {
	l.advance() // consume U
	l.advance() // consume &
	l.consumeQuoted(stringBackslashLiteral)
	l.consumeContinuations(stringBackslashLiteral)
	l.consumeUnicodeEscapeClause()
	return l.emit(TokenString)
}

// consumeContinuations advances over the segments that continue the quoted
// string just read, each read in the same mode as the first.
func (l *Lexer) consumeContinuations(mode stringBackslashMode) {
	if !l.opts.PostgreSQLStringConstants {
		return
	}
	for {
		next, continued := continuationAt(l.input, l.pos)
		if !continued {
			return
		}
		l.pos = next
		l.consumeQuoted(mode)
	}
}

// consumeUnicodeEscapeClause advances over `UESCAPE '<character>'` after a
// Unicode escape string, and over nothing when no clause follows. The server
// takes any string constant but a Unicode escape string for the character,
// and any whitespace and comments around the keyword.
func (l *Lexer) consumeUnicodeEscapeClause() {
	constant, found := unicodeEscapeClauseAt(l.input, l.pos)
	if !found {
		return
	}
	end := l.pos
	l.pos = constant
	if !l.consumeStringConstant() {
		l.pos = end
	}
}

// consumeStringConstant advances over the string constant at the current
// position -- a quoted string with its continuations, an escape string, or a
// dollar-quoted string -- and reports whether one was there.
func (l *Lexer) consumeStringConstant() bool {
	ch := l.peek()
	switch {
	case ch == '\'':
		l.consumeQuoted(stringBackslashLiteral)
		l.consumeContinuations(stringBackslashLiteral)
	case l.isPostgreSQLEscapeString(ch):
		l.advance() // consume E prefix
		l.consumeQuoted(stringBackslashEscape)
		l.consumeContinuations(stringBackslashEscape)
	case ch == '$' && l.isDollarQuotedString():
		return l.consumeDollarQuoted()
	default:
		return false
	}
	return true
}

// consumeQuoted advances over one quoted segment, from its opening quote
// through its closing one, and returns the quote.
func (l *Lexer) consumeQuoted(mode stringBackslashMode) rune {
	quote := l.advance() // consume opening quote

	for {
		ch := l.peek()
		if ch == eof {
			// Unterminated string - return what we have
			break
		}

		if ch == quote {
			if l.peekNext() == quote {
				// SQL-standard doubled-quote escape stays inside the literal.
				l.advance() // consume first quote
				l.advance() // consume second (escaped) quote
				continue
			}
			l.advance() // consume closing quote
			break
		}

		if ch == '\\' && mode == stringBackslashEscape {
			l.advance() // consume backslash
			if l.peek() != eof {
				l.advance() // consume escaped character
			}
			continue
		}

		l.advance()
	}

	return quote
}

func (l *Lexer) isPostgreSQLEscapeString(ch rune) bool {
	if l.peekNext() != '\'' {
		return false
	}
	return l.opts.PostgreSQLEscapeStrings && (ch == 'e' || ch == 'E') ||
		l.opts.ByteStringEscapes && ch == 'b'
}

func (l *Lexer) isUnicodeEscapeString(ch rune) bool {
	return l.opts.PostgreSQLStringConstants && (ch == 'u' || ch == 'U') && l.peekNext() == '&' &&
		l.peekAfterNext() == '\''
}

// isDashDashComment reports whether the -- at the current position opens a
// comment. Under [Options.NonASCIINames] a character outside ASCII after it is
// a name character, never whitespace or a control character.
func (l *Lexer) isDashDashComment() bool {
	if !l.opts.RequireWhitespaceAfterDashDash {
		return true
	}
	afterMarker := l.peekAfterNext()
	if afterMarker == eof || l.opts.NonASCIINames && afterMarker >= utf8.RuneSelf {
		return false
	}
	return unicode.IsSpace(afterMarker) || unicode.IsControl(afterMarker)
}

func (l *Lexer) isExecutableBlockComment() bool {
	remainder := l.input[l.pos:]
	switch l.opts.ExecutableComments {
	case ExecutableCommentsMySQL:
		return strings.HasPrefix(remainder, "/*!")
	case ExecutableCommentsMariaDB:
		if len(remainder) >= 4 && strings.EqualFold(remainder[:4], "/*M!") {
			return true
		}
		if !strings.HasPrefix(remainder, "/*!") {
			return false
		}
		commentVersion := parseExecutableCommentVersion(remainder, len("/*!"))
		return commentVersion.digits == 0 || commentVersion.digits < 5 ||
			commentVersion.value < 50700 || commentVersion.value > 99999
	default:
		return false
	}
}

type executableCommentVersion struct {
	value  int
	digits int
}

func parseExecutableCommentVersion(comment string, prefixLength int) executableCommentVersion {
	var version executableCommentVersion
	for i := prefixLength; i < len(comment); i++ {
		ch := comment[i]
		if ch < '0' || ch > '9' {
			break
		}
		version.digits++
		version.value = version.value*10 + int(ch-'0')
	}
	return version
}

func isStringTerminator(ch rune) bool {
	return ch == eof || ch == ';' || ch == ',' || ch == ')'
}

// scanLineComment scans a line comment (-- comment)
func (l *Lexer) scanLineComment() Token {
	l.advance() // consume first -
	l.advance() // consume second -

	l.skipToLineEnd()
	return l.emit(TokenComment)
}

// declaredCommentMarkerLen returns the length of the declared line comment
// marker that opens at the current position, or 0 when none does.
func (l *Lexer) declaredCommentMarkerLen() int {
	rest := l.input[l.pos:]
	for _, marker := range l.opts.LineComments {
		if marker != "" && strings.HasPrefix(rest, marker) {
			return len(marker)
		}
	}
	return 0
}

// scanMarkedLineComment scans a line comment whose marker, size bytes long,
// opens at the current position.
func (l *Lexer) scanMarkedLineComment(size int) Token {
	l.pos += size

	l.skipToLineEnd()
	return l.emit(TokenComment)
}

// skipToLineEnd advances to the line ending that closes a line comment: a
// line feed, or a carriage return too unless
// [Options.LineCommentsEndAtLineFeed] is set.
func (l *Lexer) skipToLineEnd() {
	for {
		ch := l.peek()
		if ch == eof || ch == '\n' || ch == '\r' && !l.opts.LineCommentsEndAtLineFeed {
			return
		}
		l.advance()
	}
}

func isHashOperatorContinuation(ch rune) bool {
	switch ch {
	case '!', '#', '%', '&', '*', '+', '-', '/', '<', '=', '>', '?', '@', '^', '|', '~':
		return true
	default:
		return false
	}
}

// scanBlockComment scans a block comment (/* comment */). Where
// NestedBlockComments asks for it, a comment holds comments, each closed by its
// own */, read by the PostgreSQL family's rules in pgsyntax.
func (l *Lexer) scanBlockComment() Token {
	if l.opts.NestedBlockComments {
		return l.scanNestedBlockComment()
	}
	return l.scanBlockToken(TokenComment)
}

// BlockCommentClosed reports whether comment, the text of a block comment
// token read under opts, ends with the */ that closes it. A block comment
// nothing closes runs to the end of the text, so its token is the last one.
// Under [Options.NestedBlockComments] each /* inside a comment needs a */ of
// its own, so `/* logs/*.csv */` is not closed there, and it is anywhere else.
func BlockCommentClosed(comment string, opts Options) bool {
	if !strings.HasPrefix(comment, "/*") {
		return false
	}
	if opts.NestedBlockComments {
		token, err := pgsyntax.Next(comment, pgsyntax.Options{})
		return err == nil && token.Kind == pgsyntax.BlockComment && token.End == len(comment)
	}
	return len(comment) >= len("/**/") && strings.HasSuffix(comment, "*/")
}

// scanNestedBlockComment reads a comment that may hold comments. One that does
// not close runs to the end of the text, as an unnested one does.
func (l *Lexer) scanNestedBlockComment() Token {
	token, err := pgsyntax.Next(l.input[l.start:], pgsyntax.Options{})
	if err != nil || token.Kind != pgsyntax.BlockComment {
		l.pos = len(l.input)
		return l.emit(TokenComment)
	}
	l.pos = l.start + token.End
	return l.emit(TokenComment)
}

func (l *Lexer) scanBlockToken(tokenType TokenType) Token {
	l.advance() // consume /
	l.advance() // consume *

	for {
		ch := l.peek()
		if ch == eof {
			// Unterminated comment - return what we have
			break
		}

		if ch == '*' && l.peekNext() == '/' {
			l.advance() // consume *
			l.advance() // consume /
			break
		}

		l.advance()
	}

	return l.emit(tokenType)
}

// scanIdentifier scans an identifier or keyword
func (l *Lexer) scanIdentifier() Token {
	for {
		ch := l.peek()
		if !l.isNamePart(ch) {
			break
		}
		l.advance()
	}
	return l.emit(TokenIdentifier)
}

// scanDollar scans the token that starts at a `$`: a positional parameter
// where [Options.DollarParameters] is set, a dollar-quoted string, a name that
// continues after the sign, or the sign as an operator.
func (l *Lexer) scanDollar() Token {
	if l.opts.DollarNames {
		if l.opts.RoutineSourceDollarQuotes && l.routine.opensSource() && l.isDollarQuotedString() {
			return l.scanDollarQuotedString()
		}
		return l.scanIdentifier()
	}
	if l.opts.DollarParameters && isASCIIDigit(l.peekNext()) {
		return l.scanParameter()
	}
	if l.isDollarQuotedString() {
		return l.scanDollarQuotedString()
	}
	if isIdentifierPart(l.peekNext()) {
		return l.scanIdentifier()
	}
	return l.scanOperator()
}

// scanParameter scans `$` and the digits after it, a positional parameter
// where [Options.DollarParameters] is set. It is an identifier token, the
// kind a number is too.
func (l *Lexer) scanParameter() Token {
	l.pos = ParameterEnd(l.input, l.pos)
	return l.emit(TokenIdentifier)
}

// isNamePart is isIdentifierPart under this lexer's options: with
// [Options.NonASCIINames], every character outside ASCII as well, and every
// character [Options.NameChars] lists.
func (l *Lexer) isNamePart(ch rune) bool {
	return isIdentifierPart(ch) || l.opts.NonASCIINames && ch >= utf8.RuneSelf ||
		strings.ContainsRune(l.opts.NameChars, ch)
}

func isASCIIDigit(ch rune) bool {
	return '0' <= ch && ch <= '9'
}

func (l *Lexer) scanTemporaryIdentifier() Token {
	l.advance()
	if l.peek() == '#' {
		l.advance()
	}
	for isIdentifierPart(l.peek()) {
		l.advance()
	}
	return l.emit(TokenIdentifier)
}

func isTemporaryIdentifierStart(ch rune) bool {
	return ch == '#' || isIdentifierStart(ch)
}

func isIdentifierStart(ch rune) bool {
	return unicode.IsLetter(ch) || ch == '_' || ch == '$'
}

func isIdentifierPart(ch rune) bool {
	return unicode.IsLetter(ch) || unicode.IsDigit(ch) || ch == '_' || ch == '$'
}

// scanBacktickedIdentifier scans a backtick-quoted identifier (MySQL style)
func (l *Lexer) scanBacktickedIdentifier() Token {
	l.advance() // consume opening backtick

	for {
		ch := l.peek()
		if ch == eof {
			// Unterminated identifier - return what we have
			break
		}

		if ch == '`' {
			if l.peekNext() == '`' {
				l.advance()
				l.advance()
				continue
			}
			l.advance() // consume closing backtick
			break
		}

		if ch == '\\' && !l.opts.LiteralBacktickBackslashes {
			l.advance() // consume backslash
			if l.peek() != eof {
				l.advance() // consume escaped character
			}
		} else {
			l.advance()
		}
	}

	return l.emit(TokenIdentifier)
}

// scanDoubleQuotedName scans "..." as a quoted name under
// [Options.DoubleQuotedNames]: a doubled quote stays inside it and a backslash
// is a character.
func (l *Lexer) scanDoubleQuotedName() Token {
	l.consumeQuoted(stringBackslashLiteral)
	return l.emit(TokenIdentifier)
}

// scanNumber scans a numeric literal, or under [Options.DigitLeadingNames] a
// name that begins with digits.
func (l *Lexer) scanNumber() Token {
	if l.opts.ExtendedNumbers {
		return l.scanExtendedNumber()
	}
	dotted := false
	for {
		ch := l.peek()
		if !unicode.IsDigit(ch) && ch != '.' {
			break
		}
		dotted = dotted || ch == '.'
		l.advance()
	}
	if l.opts.DigitLeadingNames && !dotted && l.isNamePart(l.peek()) && !l.prefixedNumber() {
		if l.consumeExponent() {
			return l.emit(TokenIdentifier)
		}
		return l.scanIdentifier()
	}
	return l.emit(TokenIdentifier) // Treat numbers as identifiers for simplicity
}

// scanExtendedNumber scans a number under [Options.ExtendedNumbers], the way
// ClickHouse's lexer skips one: a prefix, digits, a fraction and an exponent,
// each block of digits allowing an underscore between two digits. A word
// character after the number makes the word one name; a word that holds a
// dot or a sign as well is a malformed number the server refuses, and stays
// one token here.
func (l *Lexer) scanExtendedNumber() Token {
	digit := isASCIIDigit
	exponent := func(ch rune) bool { return ch == 'e' || ch == 'E' }
	next, afterNext := l.peekNext(), l.peekAfterNext()
	switch {
	case l.peek() == '0' && (next == 'x' || next == 'X') && isHexRune(afterNext):
		digit = isHexRune
		exponent = func(ch rune) bool { return ch == 'p' || ch == 'P' }
		l.advance()
		l.advance()
		l.consumeNumberBlock(digit, true)
	case l.peek() == '0' && (next == 'b' || next == 'B') && (afterNext == '0' || afterNext == '1'):
		l.advance()
		l.advance()
		l.consumeNumberBlock(digit, true)
	default:
		l.consumeNumberBlock(digit, false)
	}
	if l.peek() == '.' {
		l.advance()
		l.consumeNumberBlock(digit, true)
	}
	if exponent(l.peek()) && l.peekNext() != eof {
		l.advance()
		if ch := l.peek(); (ch == '+' || ch == '-') && l.peekNext() != eof {
			l.advance()
		}
		l.consumeNumberBlock(isASCIIDigit, true)
	}
	if isASCIIWordRune(l.peek()) {
		for isASCIIWordRune(l.peek()) {
			l.advance()
		}
	}
	return l.emit(TokenIdentifier)
}

// consumeNumberBlock advances over a block of digits, with an underscore
// allowed between two digits but not at the start of the block.
func (l *Lexer) consumeNumberBlock(digit func(rune) bool, startOfBlock bool) {
	for {
		ch := l.peek()
		switch {
		case digit(ch):
			l.advance()
		case ch == '_' && !startOfBlock && digit(l.peekNext()):
			l.advance()
		default:
			return
		}
		startOfBlock = false
	}
}

// isHexRune reports an ASCII hexadecimal digit.
func isHexRune(ch rune) bool {
	return '0' <= ch && ch <= '9' || 'a' <= ch && ch <= 'f' || 'A' <= ch && ch <= 'F'
}

// isASCIIWordRune reports an ASCII letter, digit or underscore, the
// characters ClickHouse reads as part of a word.
func isASCIIWordRune(ch rune) bool {
	return isASCIIDigit(ch) || 'a' <= ch && ch <= 'z' || 'A' <= ch && ch <= 'Z' || ch == '_'
}

// prefixedNumber reports whether the 0 just read opens a hexadecimal number,
// 0x and at least one hexadecimal digit, or a bit number, 0b and at least one
// binary digit, with no name character after the digits. The prefix is lower
// case: measured on MySQL 8.4.13 and MariaDB 11.8.9, 0X1F and 0B101 are names,
// as 0xg and 0x1fg are. The number stays the 0 alone, as it is read without
// [Options.DigitLeadingNames], and the prefix and digits a second token.
func (l *Lexer) prefixedNumber() bool {
	if l.input[l.start:l.pos] != "0" {
		return false
	}
	var digit func(byte) bool
	switch l.peek() {
	case 'x':
		digit = func(b byte) bool { return '0' <= b && b <= '9' || 'a' <= b && b <= 'f' || 'A' <= b && b <= 'F' }
	case 'b':
		digit = func(b byte) bool { return b == '0' || b == '1' }
	default:
		return false
	}
	end := l.pos + 1
	for end < len(l.input) && digit(l.input[end]) {
		end++
	}
	if end == l.pos+1 {
		return false
	}
	next, _ := utf8.DecodeRuneInString(l.input[end:])
	return end == len(l.input) || !l.isNamePart(next)
}

// consumeExponent advances over the exponent of a number, e or E, an optional
// sign and at least one digit, and reports false, advancing nothing, where
// none starts at the current position.
func (l *Lexer) consumeExponent() bool {
	if ch := l.peek(); ch != 'e' && ch != 'E' {
		return false
	}
	digit := l.peekNext()
	if digit == '+' || digit == '-' {
		digit = l.peekAfterNext()
	}
	if !isASCIIDigit(digit) {
		return false
	}
	l.advance() // consume e
	if ch := l.peek(); ch == '+' || ch == '-' {
		l.advance()
	}
	for isASCIIDigit(l.peek()) {
		l.advance()
	}
	return true
}

// scanOperator scans operators and other symbols
func (l *Lexer) scanOperator() Token {
	l.advance()
	return l.emit(TokenOperator)
}

// isDollarQuotedString reports whether a dollar-quoted string the options
// allow opens at the current position.
func (l *Lexer) isDollarQuotedString() bool {
	_, ok := l.openingDollarTag()
	return ok
}

// openingDollarTag reports the length of the tag that opens a dollar-quoted
// string at the current position, as [DollarQuotes.Opening] reads it.
func (l *Lexer) openingDollarTag() (int, bool) {
	return l.quotes.Opening(l.pos)
}

// scanDollarQuotedString scans a PostgreSQL dollar-quoted string literal
func (l *Lexer) scanDollarQuotedString() Token {
	tagStart := l.pos
	if !l.consumeDollarQuoted() {
		// Invalid tag character - treat as regular operator
		l.pos = tagStart + 1
		return l.emit(TokenOperator)
	}
	return l.emit(TokenString)
}

// consumeDollarQuoted advances over a dollar-quoted string. It reports false,
// and advances over nothing, when the opening tag holds a character no tag
// may.
func (l *Lexer) consumeDollarQuoted() bool {
	// The opening tag, such as "$$" or "$tag$". It ends at an ASCII dollar
	// sign, so the position after it is on a character boundary.
	length, ok := l.openingDollarTag()
	if !ok {
		return false
	}
	openingTag := l.input[l.pos : l.pos+length]
	l.pos += length

	// Scan until we find the matching closing tag
	for {
		ch := l.peek()
		if ch == eof {
			// Unterminated dollar-quoted string - return what we have
			break
		}

		if ch == '$' {
			// Check if this might be the start of the closing tag
			remainingInput := l.input[l.pos:]
			if strings.HasPrefix(remainingInput, openingTag) {
				// Found matching closing tag
				tagEnd := l.pos + len(openingTag)
				for l.pos < tagEnd {
					l.advance()
				}
				break
			}
		}

		l.advance()
	}

	return true
}

// alternativeQuoteClosing is the character that closes an alternative-quoted
// literal opened with delimiter: the mate of an opening bracket, and the
// delimiter itself otherwise.
func alternativeQuoteClosing(delimiter rune) rune {
	switch delimiter {
	case '[':
		return ']'
	case '{':
		return '}'
	case '<':
		return '>'
	case '(':
		return ')'
	default:
		return delimiter
	}
}

// alternativeQuoteIntroducerLength is the length of the q or nq at the current
// position when a delimiter and an opening quote follow it as Oracle's
// alternative quoting needs, and 0 otherwise.
func (l *Lexer) alternativeQuoteIntroducerLength() int {
	rest := l.input[l.pos:]
	length := 0
	switch {
	case len(rest) >= 1 && (rest[0] == 'q' || rest[0] == 'Q'):
		length = 1
	case len(rest) >= 2 && (rest[0] == 'n' || rest[0] == 'N') && (rest[1] == 'q' || rest[1] == 'Q'):
		length = 2
	default:
		return 0
	}
	if len(rest) <= length || rest[length] != '\'' {
		return 0
	}
	delimiter, _ := utf8.DecodeRuneInString(rest[length+1:])
	if length+1 >= len(rest) || delimiter == '\'' || unicode.IsSpace(delimiter) {
		return 0
	}
	return length
}

// scanAlternativeQuote scans q'[...]' or nq'[...]' as one string token, ending
// at the delimiter's closing form and a quote, or at the end of the input.
func (l *Lexer) scanAlternativeQuote() Token {
	l.pos += l.alternativeQuoteIntroducerLength() + 1
	closing := alternativeQuoteClosing(l.advance())
	for l.pos < len(l.input) {
		ch := l.advance()
		if ch == closing && l.peek() == '\'' {
			l.advance()
			break
		}
	}
	return l.emit(TokenString)
}
