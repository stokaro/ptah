// Package sensitivesql hides the statements of a migration that its author
// marked with `-- atlas:sensitive`.
//
// The directive stands above a statement that carries a secret, usually a
// password that a template filled in. The statement runs as written, and every
// text about it shows it without its values: a report, a log line, an error and
// the row of a revision table. [Marks] is the one owner of that form, so the
// texts agree. Which statements a directive marks is
// [sqlutil.SourceStatement.Sensitive].
package sensitivesql

import (
	"cmp"
	"errors"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/secretmask"
)

// Mask stands in place of what is hidden.
const Mask = "***"

// Marks are the marked statements of one migration body. The zero value marks
// none, and its methods return what they are given.
type Marks struct {
	statements []statement
	// values are the literals of the marked statements, without their quotes,
	// and regions the text from the first hidden token of each to its last.
	values, regions []string
}

// statement is a marked statement in one spelling, and what is shown for it.
type statement struct{ written, shown string }

// Of reads the marked statements of body, split by the rules of dialect.
func Of(body, dialect string) Marks {
	if !strings.Contains(strings.ToLower(body), "atlas:sensitive") {
		return Marks{}
	}
	var marks Marks
	reader := reading{options: lexer.Options{}, doubleQuotes: true}
	if name := platform.NormalizeDialect(dialect); name != "" {
		described, _ := platform.Lookup(name)
		reader.options = dialectlexer.Options(name)
		reader.doubleQuotes = described.Quoting.Style != descriptor.QuoteDouble && described.Quoting.Style != descriptor.QuoteBracket
	}
	for _, source := range sqlutil.SplitSourceStatements(body, dialect) {
		if !source.Sensitive {
			continue
		}
		written := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(source.Text), ";"))
		for _, spelling := range []string{written, strings.TrimSpace(sqlutil.StripCommentsForDialect(written, dialect))} {
			hidden := reader.hiddenIn(spelling)
			if hidden.region == "" {
				continue
			}
			marks.statements = append(marks.statements, statement{written: spelling, shown: hidden.shown})
			marks.values = append(marks.values, hidden.values...)
			marks.regions = append(marks.regions, hidden.region)
		}
	}
	slices.SortStableFunc(marks.statements, func(a, b statement) int { return cmp.Compare(len(b.written), len(a.written)) })
	return marks
}

// None reports that the body marks no statement that holds a value.
func (m Marks) None() bool { return len(m.statements) == 0 }

// Statement returns one statement of the body as it is shown, and a statement
// that is not marked as it is. The text may be the statement as the file spells
// it or as the migrator sent it, with or without its terminator.
func (m Marks) Statement(text string) string {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";"))
	for _, marked := range m.statements {
		if marked.written == trimmed {
			return strings.Replace(text, marked.written, marked.shown, 1)
		}
	}
	return text
}

// Text returns text without the values of the marked statements. It shows a
// marked statement as [Marks.Statement] does, and hides a value, and a piece of
// one that a database server quotes: MySQL cuts the text it quotes after eighty
// characters, and a server that refused a token quotes that token alone.
func (m Marks) Text(text string) string {
	if m.None() || text == "" {
		return text
	}
	for _, marked := range m.statements {
		text = strings.ReplaceAll(text, marked.written, marked.shown)
	}
	text = secretmask.Mask(text, m.values, nil, Mask)
	for _, value := range m.values {
		for _, quote := range quotes {
			quoted := string(quote)
			text = strings.ReplaceAll(text, quoted+value+quoted, quoted+Mask+quoted)
		}
	}
	return m.withoutQuotedPieces(text)
}

// Error returns err with the message [Marks.Text] makes of its own, or err
// itself when the message holds nothing to hide. Each error below it that
// [errors.Unwrap] reaches reads the same way, and [errors.Is] and [errors.As]
// answer for the original chain, whose own fields still hold what the server
// sent.
func (m Marks) Error(err error) error {
	if err == nil || m.Text(err.Error()) == err.Error() {
		return err
	}
	return &hiddenError{err: err, marks: m}
}

type hiddenError struct {
	err   error
	marks Marks
}

func (e *hiddenError) Error() string        { return e.marks.Text(e.err.Error()) }
func (e *hiddenError) Unwrap() error        { return e.marks.Error(errors.Unwrap(e.err)) }
func (e *hiddenError) Is(target error) bool { return errors.Is(e.err, target) }
func (e *hiddenError) As(target any) bool   { return errors.As(e.err, target) }

// quotes are the characters a server quotes a piece of a statement in.
const quotes = "'\"`"

// The lengths from which a piece of a hidden text is hidden: one that begins
// with its own quote, one that a quote opens, and one that a quote opens and
// closes. A shorter one is more likely a word of the server's.
const (
	shortestQuotePiece  = 3
	shortestOpenPiece   = 4
	shortestQuotedPiece = 2
)

// withoutQuotedPieces hides each piece of a region that follows a quote.
func (m Marks) withoutQuotedPieces(text string) string {
	var shown strings.Builder
	for at := 0; at < len(text); {
		if !strings.ContainsRune(quotes, rune(text[at])) {
			shown.WriteByte(text[at])
			at++
			continue
		}
		if width := m.piece(text[at:]); width >= shortestQuotePiece {
			shown.WriteString(Mask)
			at += width
			continue
		}
		shown.WriteByte(text[at])
		at++
		width := m.piece(text[at:])
		closed := at+width < len(text) && text[at+width] == text[at-1]
		if width >= shortestOpenPiece || closed && width >= shortestQuotedPiece {
			shown.WriteString(Mask)
			at += width
		}
	}
	return shown.String()
}

// piece returns how many bytes at the start of text stand in a region.
func (m Marks) piece(text string) int {
	longest := 0
	for _, region := range m.regions {
		for longest < len(text) && strings.Contains(region, text[:longest+1]) {
			longest++
		}
	}
	return longest
}

// reading is how a dialect spells the parts of a statement.
type reading struct {
	options lexer.Options
	// doubleQuotes reports that "..." may be a string rather than a name.
	doubleQuotes bool
}

// hiddenText is what a statement hides.
type hiddenText struct {
	shown, region string
	values        []string
}

// hiddenIn finds the literals and the comments of a statement and hides the
// text from the first to the last of them, up to the last quote. A password
// that holds a quote of its own ends its literal early, and the rest of it then
// reads as names and operators between two quotes. An account name, 'bob'@'%',
// is not hidden before the first value.
func (r reading) hiddenIn(sql string) hiddenText {
	tokens := r.tokens(sql)
	start, end := -1, -1
	var values []string
	for index, token := range tokens {
		if !r.hides(tokens, index) {
			continue
		}
		if start < 0 {
			start = token.Start
		}
		end = token.End
		if token.Type == lexer.TokenComment {
			continue
		}
		values = append(values, strings.Trim(token.Value, quotes+"$"))
		if value, ok := lexer.StringValue(token.Value, r.options); ok {
			values = append(values, value)
		}
	}
	if start < 0 {
		return hiddenText{shown: sql}
	}
	end = max(end, strings.LastIndex(sql, "'")+1)
	if r.doubleQuotes {
		end = max(end, strings.LastIndex(sql, `"`)+1)
	}
	values = slices.DeleteFunc(values, func(value string) bool { return strings.TrimSpace(value) == "" })
	return hiddenText{shown: sql[:start] + Mask + sql[end:], region: sql[start:end], values: values}
}

// tokens are the tokens of sql without its white space.
func (r reading) tokens(sql string) []lexer.Token {
	var tokens []lexer.Token
	scanner := lexer.NewLexerWithOptions(sql, r.options)
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenWhitespace {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

// hides reports a token that may hold a value: a string, a number, a comment,
// and a password that Oracle spells as a name.
func (r reading) hides(tokens []lexer.Token, index int) bool {
	token := tokens[index]
	switch {
	case token.Type == lexer.TokenComment, token.Type == lexer.TokenUnknown, isNumber(tokens, index), isNamedPassword(tokens, index):
		return true
	case token.Type == lexer.TokenString:
		return (r.doubleQuotes || token.Value[0] != '"') && token.Value[0] != '`' && !isAccount(tokens, index)
	}
	return false
}

// isNumber reports a token that begins with a digit, or that continues one with
// nothing between them, as the rest of 0x1F does.
func isNumber(tokens []lexer.Token, index int) bool {
	token := tokens[index]
	if '0' <= token.Value[0] && token.Value[0] <= '9' {
		return true
	}
	return token.Type == lexer.TokenIdentifier && index > 0 && tokens[index-1].End == token.Start && isNumber(tokens, index-1)
}

// isNamedPassword reports the password of Oracle's IDENTIFIED BY password and
// of the REPLACE clause after it. A reference to a variable, $PTAH_SECRET_X,
// holds no value.
func isNamedPassword(tokens []lexer.Token, index int) bool {
	if tokens[index].Value[0] == '$' {
		return false
	}
	if follows(tokens, index, "BY") && follows(tokens, index-1, "IDENTIFIED") {
		return true
	}
	return follows(tokens, index, "REPLACE") && slices.ContainsFunc(tokens[:index], func(token lexer.Token) bool {
		return token.MatchIdentifierValue("IDENTIFIED")
	})
}

// isAccount reports a string that names an account: the first one after USER,
// ROLE or LOGIN, and each side of the "@" of a MySQL account.
func isAccount(tokens []lexer.Token, index int) bool {
	if follows(tokens, index, "USER") || follows(tokens, index, "ROLE") || follows(tokens, index, "LOGIN") ||
		follows(tokens, index, "EXISTS") {
		return true
	}
	if index > 1 && tokens[index-1].Value == "@" && tokens[index-2].Type == lexer.TokenString {
		return isAccount(tokens, index-2) || nameBefore(tokens, index-2)
	}
	return index+1 < len(tokens) && tokens[index+1].Value == "@" && nameBefore(tokens, index)
}

// nameBefore reports that the string at index stands where a statement names an
// account rather than where it gives a value.
func nameBefore(tokens []lexer.Token, index int) bool {
	return !slices.ContainsFunc([]string{"BY", "PASSWORD", "AS", "VALUES"}, func(keyword string) bool {
		return follows(tokens, index, keyword)
	}) && (index == 0 || tokens[index-1].Value != "=" && tokens[index-1].Value != "(")
}

// follows reports that keyword stands right before index.
func follows(tokens []lexer.Token, index int, keyword string) bool {
	return index > 0 && index <= len(tokens) && tokens[index-1].MatchIdentifierValue(keyword)
}
