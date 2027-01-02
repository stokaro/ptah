// Package chddl reads the words of one ClickHouse statement that defines an
// object of the server: a workload entity, a settings profile or a named
// collection. It holds the lexical half of each grammar, so a declaration and
// the statement the server prints back are read by the same rules.
package chddl

import (
	"fmt"
	"regexp"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlident"
)

// Kind is what a token is in these grammars.
type Kind int

// Word is a bare word, a keyword or a name. Quoted is a name in quotes, held
// without them. String is a string literal, held with its quotes, and Number a
// number without its sign. Invalid holds the rest of a text the grammars cannot
// read.
const (
	Word Kind = iota
	Quoted
	Number
	String
	Punct
	Invalid
)

// Token is one token of a statement.
type Token struct {
	Kind Kind
	Text string
	// start is where a number begins in the text, which [tokenize] reads
	// the number's text from.
	start int
}

// Reader is a cursor over the tokens of one statement.
type Reader struct {
	subject string
	secret  bool
	tokens  []Token
	pos     int
}

// Read returns a reader of text, a statement that defines subject, such as
// "workload entity", which an error names.
func Read(subject, text string) *Reader { return &Reader{subject: subject, tokens: tokenize(text)} }

// ReadSecret is [Read] for a statement whose literals are secrets: an error
// says where a literal stands and never what it holds.
func ReadSecret(subject, text string) *Reader {
	return &Reader{subject: subject, secret: true, tokens: tokenize(text)}
}

// Invalid refuses a statement with a token the grammars cannot read.
func (r *Reader) Invalid() error {
	for _, token := range r.tokens {
		if token.Kind == Invalid {
			if r.secret {
				return fmt.Errorf("syntax error in %s statement: a token ClickHouse does not read", r.subject)
			}
			return fmt.Errorf("syntax error in %s statement at %q", r.subject, token.Text)
		}
	}
	return nil
}

// Skip steps over count tokens.
func (r *Reader) Skip(count int) { r.pos += count }

// Keywords steps over the words in order, and over none where one is missing.
func (r *Reader) Keywords(words ...string) bool {
	for i, word := range words {
		if !r.PeekKeywordAt(i, word) {
			return false
		}
	}
	r.pos += len(words)
	return true
}

// number is the text of a number literal. A token that starts with a digit and
// is none, such as 20G, is a size only inside quotes.
var number = regexp.MustCompile(`^(?i:0x[0-9a-f]+|0b[01]+|([0-9]+\.?[0-9]*|\.[0-9]+)(e[+-]?[0-9]+)?)$`)

// Literal reads the literal a setting or an item takes as a value: a number, a
// string, or true or false. A number keeps its sign and a string its quotes.
func (r *Reader) Literal() (string, error) {
	negative := r.Punct("-")
	value := r.Current()
	word := value.Kind == Word && (strings.EqualFold(value.Text, "true") || strings.EqualFold(value.Text, "false"))
	switch {
	case r.Done(), value.Kind != Number && value.Kind != String && !word, negative && value.Kind != Number,
		value.Kind == Number && !number.MatchString(value.Text):
		return "", r.Fail("expected a number, a string, true or false")
	}
	r.pos++
	switch {
	case negative:
		return "-" + value.Text, nil
	case word:
		return strings.ToLower(value.Text), nil
	default:
		return value.Text, nil
	}
}

// NameOrText reads a name, or a string literal that stands for one, which the
// server takes where a statement names a role or a settings profile.
func (r *Reader) NameOrText() (string, error) {
	if token := r.Current(); !r.Done() && token.Kind == String {
		if name, ok := Text(token.Text); ok {
			r.pos++
			return name, nil
		}
	}
	return r.Name()
}

// Names reads a list of names with read, one or more with commas between.
func Names(r *Reader, read func() (string, error)) ([]string, error) {
	var names []string
	for {
		name, err := read()
		if err != nil {
			return nil, err
		}
		names = append(names, name)
		if !r.Punct(",") {
			return names, nil
		}
	}
}

// End requires the end of the statement, past an optional semicolon.
func (r *Reader) End() error {
	r.Punct(";")
	if !r.Done() {
		return r.Fail("unexpected text after the statement")
	}
	return nil
}

// Text is the value of a string literal, without its quotes and with its
// escapes read, and false for any other text.
func Text(literal string) (string, bool) {
	if !strings.HasPrefix(literal, "'") {
		return "", false
	}
	return lexer.StringValue(literal, options)
}

// Value is the literal of a value a format writes without SQL quotes: a number,
// true and false as they are, and any other text as a string. Digits behind a
// zero are text, since a number would lose the zero.
func Value(text string) string {
	reader := Read("value", text)
	digits := strings.TrimPrefix(text, "-")
	padded := len(digits) > 1 && digits[0] == '0' && isDigit(digits[1])
	if reader.Invalid() == nil && !padded {
		if value, err := reader.Literal(); err == nil && reader.Done() && !strings.HasPrefix(value, "'") {
			return value
		}
	}
	return QuoteText(text)
}

// QuoteText writes text as a string literal.
func QuoteText(text string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(text) + "'"
}

// Quote writes name bare where it is a plain identifier and no word of
// reserved, each in upper case, and in backticks otherwise.
func Quote(name string, reserved map[string]bool) string {
	if name == "" || reserved[strings.ToUpper(name)] {
		return sqlident.Quote(platform.ClickHouse, name)
	}
	for i, r := range name {
		letter := r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
		if !letter && (i == 0 || r < '0' || r > '9') {
			return sqlident.Quote(platform.ClickHouse, name)
		}
	}
	return name
}

// Current is the token the reader stands at, and an empty one past the end.
func (r *Reader) Current() Token {
	if r.pos >= len(r.tokens) {
		return Token{Kind: Punct}
	}
	return r.tokens[r.pos]
}

// Done reports the end of the statement.
func (r *Reader) Done() bool { return r.pos >= len(r.tokens) }

// PeekKeyword reports whether the current token is word.
func (r *Reader) PeekKeyword(word string) bool {
	return r.PeekKeywordAt(0, word)
}

// PeekKeywordAt reports whether the token offset places after the current one
// is word.
func (r *Reader) PeekKeywordAt(offset int, word string) bool {
	i := r.pos + offset
	return i < len(r.tokens) && r.tokens[i].Kind == Word && strings.EqualFold(r.tokens[i].Text, word)
}

// PeekPunctAt reports whether the token offset places after the current one is
// the punctuation text.
func (r *Reader) PeekPunctAt(offset int, text string) bool {
	i := r.pos + offset
	return i < len(r.tokens) && r.tokens[i].Kind == Punct && r.tokens[i].Text == text
}

// Keyword steps over word, and reports whether it stood there.
func (r *Reader) Keyword(word string) bool {
	if !r.PeekKeyword(word) {
		return false
	}
	r.pos++
	return true
}

// Punct steps over the punctuation text, and reports whether it stood there.
func (r *Reader) Punct(text string) bool {
	token := r.Current()
	if token.Kind != Punct || token.Text != text || r.Done() {
		return false
	}
	r.pos++
	return true
}

// Name reads a name: a word, which may be a keyword, since the server reads
// one as a name wherever a name stands, or a quoted name.
func (r *Reader) Name() (string, error) {
	token := r.Current()
	if r.Done() || token.Kind != Quoted && token.Kind != Word {
		return "", r.Fail("expected a name")
	}
	r.pos++
	return token.Text, nil
}

// Fail refuses the statement at the current token, which the error quotes
// unless the statement holds secrets: an unquoted secret reads as a word.
func (r *Reader) Fail(message string) error {
	at := "the end of the statement"
	switch token := r.Current(); {
	case r.Done():
	case r.secret && token.Kind != Punct:
		at = "a word or a value"
	default:
		at = fmt.Sprintf("%q", token.Text)
	}
	return fmt.Errorf("syntax error in %s statement: %s, found %s", r.subject, message, at)
}

// options are the lexical rules of ClickHouse, which the migrator splits a
// migration by and the server reads a statement by: nested block comments,
// line comments that end at a line feed, typographic quotes, and the escapes
// of a quoted name.
var options = dialectlexer.Options(platform.ClickHouse)

// tokenize reads text with the shared ClickHouse lexer into words, quoted
// names, numbers, strings and punctuation, skipping white space and comments.
// A quoted name is returned as the name it stands for, its quotes removed and
// its escapes decoded; a string keeps its quotes, since the model holds the
// literal. A token the grammar has no use for, a quote or block comment that
// never ends, and an escape the server refuses end the tokens with
// Invalid holding the rest of the text, so a reader refuses what it
// cannot read rather than reading it differently from the server.
func tokenize(text string) []Token {
	scanner := lexer.NewLexerWithOptions(text, options)
	var tokens []Token
	for read := scanner.NextToken(); read.Type != lexer.TokenEOF; read = scanner.NextToken() {
		if read.Type == lexer.TokenWhitespace || read.Type == lexer.TokenComment && !openBlockComment(read.Value) {
			continue
		}
		tok := classify(text, read)
		if tok.Kind == Number {
			// The lexer reads 1.5e-3 as several tokens; the number is the
			// run of them with no space between, and a token that runs past
			// it is one the grammar cannot read.
			end := numberEnd(text, read.Start)
			for read.End < end {
				read = scanner.NextToken()
			}
			tok.Text = text[tok.start:end]
			if read.End != end {
				tok.Kind = Invalid
			}
		}
		if tok.Kind == Invalid {
			return append(tokens, Token{Kind: Invalid, Text: text[read.Start:]})
		}
		tokens = append(tokens, tok)
	}
	return tokens
}

// classify is the grammar's token for one token of the shared lexer read
// from text.
func classify(text string, read lexer.Token) Token {
	value := read.Value
	invalid := Token{Kind: Invalid, Text: value}
	switch read.Type {
	case lexer.TokenSemicolon:
		return Token{Kind: Punct, Text: ";"}
	case lexer.TokenString:
		if _, ok := lexer.StringValue(value, options); !ok {
			return invalid
		}
		if strings.HasPrefix(value, `"`) {
			name, _ := lexer.StringValue(value, options)
			return Token{Kind: Quoted, Text: name}
		}
		return Token{Kind: String, Text: value}
	case lexer.TokenIdentifier:
		return identifier(read)
	case lexer.TokenOperator:
		if value == "." && read.End < len(text) && isDigit(text[read.End]) {
			return Token{Kind: Number, start: read.Start}
		}
		if len(value) == 1 && strings.IndexByte("(),=-+.", value[0]) >= 0 {
			return Token{Kind: Punct, Text: value}
		}
	}
	return invalid
}

// openBlockComment reports a block comment that never ends, which reads the
// rest of the text as comment text.
func openBlockComment(comment string) bool {
	return strings.HasPrefix(comment, "/*") && !lexer.BlockCommentClosed(comment, options)
}

// identifier is the grammar's token for an identifier of the shared lexer: a
// number, a bare word, or a name in backticks or typographic double quotes.
func identifier(read lexer.Token) Token {
	value := read.Value
	switch {
	case strings.HasPrefix(value, "\u201c"):
		name, closed := strings.CutSuffix(strings.TrimPrefix(value, "\u201c"), "\u201d")
		if !closed {
			return Token{Kind: Invalid, Text: value}
		}
		return Token{Kind: Quoted, Text: name}
	case strings.HasPrefix(value, "`"):
		name, ok := backtickedName(value)
		if !ok {
			return Token{Kind: Invalid, Text: value}
		}
		return Token{Kind: Quoted, Text: name}
	case isDigit(value[0]):
		return Token{Kind: Number, start: read.Start}
	default:
		return Token{Kind: Word, Text: value}
	}
}

// backtickedName is the name a backticked identifier stands for: a doubled
// backtick stands for one, and a backslash escape reads as in a string
// ([lexer.ControlAndHexEscape]), so `\x70` is the name r. It reports false
// for a name whose closing backtick is missing and for an escape the server
// refuses.
func backtickedName(value string) (string, bool) {
	inner, closed := strings.CutSuffix(strings.TrimPrefix(value, "`"), "`")
	if !closed || len(value) < 2 {
		return "", false
	}
	var name strings.Builder
	for i := 0; i < len(inner); i++ {
		switch {
		case inner[i] == '\\' && i+1 < len(inner):
			decoded, size, ok := lexer.ControlAndHexEscape(inner[i+1:])
			if !ok {
				return "", false
			}
			name.WriteString(decoded)
			i += size
		case inner[i] == '`' && i+1 < len(inner) && inner[i+1] == '`':
			name.WriteByte('`')
			i++
		case inner[i] == '`' || inner[i] == '\\':
			return "", false
		default:
			name.WriteByte(inner[i])
		}
	}
	return name.String(), true
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// numberEnd returns the index after the number at start, an exponent's sign
// included.
func numberEnd(text string, start int) int {
	i := start
	for i < len(text) && (isWordByte(text[i]) || text[i] == '.' ||
		(text[i] == '+' || text[i] == '-') && (text[i-1] == 'e' || text[i-1] == 'E')) {
		i++
	}
	return i
}

func isWordByte(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}
