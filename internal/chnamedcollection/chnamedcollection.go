// Package chnamedcollection keeps the values of ClickHouse named collections
// out of everything Ptah prints or writes.
//
// A named collection holds the credentials of an integration. A statement Ptah
// writes names an environment variable where a value would stand, `k =
// $PTAH_SECRET_COLLECTION_C_K`, which ClickHouse refuses as a syntax error, so a
// migration file run without Ptah stores no other value. [Expand] writes the
// value in its place right before the statement is sent. A statement written by
// hand may hold the value itself, and [Values] finds it, so a log line, an error
// and a revision table can leave it out.
//
// Package [ptah.run/internal/rolepassword] holds the form of a reference and
// the lookup of a value, which role passwords share.
package chnamedcollection

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/chddl"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/rolepassword"
)

// Prefix starts the name of every variable the value of a collection is read
// from unless the declaration names one of its own.
const Prefix = "PTAH_SECRET_COLLECTION_"

// Variable is the environment variable the value of key in collection is read
// from: [Prefix], the two names in upper case with an underscore between them,
// and an underscore for every character a variable name cannot hold.
func Variable(collection, key string) string {
	return Prefix + rolepassword.NamePart(collection) + "_" + rolepassword.NamePart(key)
}

// ErrReference is what [Expand] wraps when a statement names a variable where
// its value would reach something other than a collection, or in a spelling
// that would store the name instead of the value.
var ErrReference = errors.New("a PTAH_SECRET_ variable stands only after the = of a key in CREATE NAMED COLLECTION or ALTER NAMED COLLECTION")

// Expanded is a statement with the values it names written in, and those
// values as the statement and a server's message spell them.
type Expanded struct {
	Text   string
	Values []string
}

// Expand writes in statement the value of every variable it names as a value of
// a named collection, read through lookup, and returns a statement that names
// none as it is. A reference in another place or in quotes, one outside the
// PTAH_SECRET_ prefix in upper case, and a variable lookup does not find refuse
// the statement. The error names the variable and never a value.
func Expand(statement string, lookup func(string) (string, bool)) (Expanded, error) {
	if !strings.Contains(strings.ToUpper(statement), strings.TrimPrefix(rolepassword.ReferencePrefix, "$")) {
		return Expanded{Text: statement}, nil
	}
	tokens := significant(statement)
	positions := valuePositions(statement, tokens)
	var b strings.Builder
	var values []string
	last := 0
	for i, token := range tokens {
		if variable, quoted := quotedReference(token); quoted && positions[i] {
			return Expanded{}, fmt.Errorf("%w: %s at offset %d would store that text as the value; write $%s without quotes",
				ErrReference, token.Value, token.Start, strings.ToUpper(variable))
		}
		variable, reference := rolepassword.ReferenceVariable(token.Value)
		if token.Type != lexer.TokenIdentifier || !reference {
			continue
		}
		if !positions[i] {
			return Expanded{}, fmt.Errorf("%w: %s at offset %d", ErrReference, token.Value, token.Start)
		}
		if _, named := rolepassword.Named(token.Value); !named {
			return Expanded{}, fmt.Errorf("%w: %s is not spelled with the PTAH_SECRET_ prefix in upper case", ErrReference, token.Value)
		}
		value, set := lookup(variable)
		if !set {
			return Expanded{}, fmt.Errorf("a value of a named collection comes from the environment variable %s, which is not set", variable)
		}
		literal := chddl.QuoteText(value)
		values = append(values, spellings(value, literal)...)
		b.WriteString(statement[last:token.Start])
		b.WriteString(literal)
		last = token.End
	}
	if last == 0 {
		return Expanded{Text: statement}, nil
	}
	b.WriteString(statement[last:])
	return Expanded{Text: b.String(), Values: values}, nil
}

// spellings are the value as it is, as its literal spells it and as a quoted Go
// string does, each once.
func spellings(value, literal string) []string {
	quoted := strconv.Quote(value)
	written := []string{value, literal[1 : len(literal)-1], quoted[1 : len(quoted)-1]}
	slices.SortFunc(written, func(a, b string) int { return len(b) - len(a) })
	return slices.DeleteFunc(slices.Compact(written), func(text string) bool { return text == "" })
}

// Literals are the values of a named collection that sql holds as text: what
// follows the = of a key in CREATE and ALTER NAMED COLLECTION. A value of several
// tokens, such as a number with its sign, is one of them. Where the text is no
// value the server takes, the rest of the statement belongs to it, because a
// secret without quotes can hold a comma or a word of the statement. A reference
// to a variable is none.
func Literals(sql string) []lexer.Token {
	if !strings.Contains(strings.ToUpper(sql), "COLLECTION") {
		return nil
	}
	tokens := significant(sql)
	var literals []lexer.Token
	for _, value := range valuesOf(sql, tokens) {
		if _, reference := rolepassword.Named(spelled(tokens[value.first : value.last+1])); value.taken && reference {
			continue
		}
		literals = append(literals, lexer.Token{Type: lexer.TokenString, Value: sql[value.start:value.end], Start: value.start, End: value.end})
	}
	return literals
}

// Words are the texts a message can quote of the values [Literals] returns: each
// value, and each word of one that has several.
func Words(sql string) []string {
	var words []string
	for _, literal := range Literals(sql) {
		words = append(words, literal.Value)
		inner := significant(literal.Value)
		for _, token := range inner {
			if len(inner) > 1 && token.Type != lexer.TokenOperator {
				words = append(words, token.Value)
			}
		}
	}
	return slices.DeleteFunc(words, func(word string) bool { return word == "" })
}

// literal is a literal the server takes as a value, in the spelling [spelled] gives
// it: a number with its sign, in decimal, hexadecimal or binary digits that a single
// underscore may group, or inf, infinity or nan; true, false or null; a string in
// single quotes or typographic ones; and a string written in the digits of its
// bytes. Measured with formatQuery on ClickHouse 24.10 and 26.12. The server also
// refuses a number that is too large for it, which this does not tell.
var literal = regexp.MustCompile(`^(?:[-+]? ?(?:` + strings.Join([]string{
	`(?:` + digits + `(?:\.(?:` + digits + `)?)?|\.` + digits + `)(?:[eE][-+]?` + digits + `)?`,
	`0[xX]` + hexDigits + `(?:\.(?:` + hexDigits + `)?)?(?:[pP][-+]?` + digits + `)?`,
	`0b[01](?:_?[01])*`,
	`(?i:inf|infinity|nan)`,
}, "|") + `)|` + strings.Join([]string{
	`(?i:true|false|null)`,
	`'(?:[^'\\]|''|\\[^x]|\\x[^'][^'])*'`,
	`‘[^’]*’`,
	`[xX]'[0-9a-fA-F]*'`,
	`[bB]'[01]*'`,
}, "|") + `)$`)

// digits and hexDigits are the digits of a number, which single underscores may
// group.
const (
	digits    = `\d(?:_?\d)*`
	hexDigits = `[0-9a-fA-F](?:_?[0-9a-fA-F])*`
)

// WithoutValues is statement with one fixed literal in place of every value of a
// named collection, a reference to a variable among them. It is for a question
// about the statement, such as how the server reads it: the server refuses a
// reference as a syntax error, and keeps the text of a question in its query log.
// A text that is no value, such as 'a' 'b' or an unquoted word, becomes a word, and
// the rest of its statement goes with it ([Literals]). The server refuses the
// result as it refuses the statement.
func WithoutValues(statement string) string {
	if !strings.Contains(strings.ToUpper(statement), "COLLECTION") {
		return statement
	}
	tokens := significant(statement)
	var b strings.Builder
	last := 0
	for _, value := range valuesOf(statement, tokens) {
		b.WriteString(statement[last:value.start])
		if value.taken {
			b.WriteString("'value'")
		} else {
			b.WriteString("value")
		}
		last = value.end
	}
	return b.String() + statement[last:]
}

// takes reports whether the server takes value as the value of a key.
func takes(value []lexer.Token) bool {
	text := spelled(value)
	_, reference := MeantReference(text)
	return reference || literal.MatchString(text) || isHeredoc(value) || callsDisk(value)
}

// spelled is the text of tokens, with one space where anything stands between two
// of them. The lexer reads a number as several tokens.
func spelled(tokens []lexer.Token) string {
	var b strings.Builder
	for i, token := range tokens {
		if i > 0 && tokens[i-1].End != token.Start {
			b.WriteByte(' ')
		}
		b.WriteString(token.Value)
	}
	return b.String()
}

// isHeredoc reports a value of one string in dollar quotes, which the lexer reads as
// a string only where the closing tag stands.
func isHeredoc(value []lexer.Token) bool {
	return len(value) == 1 && value[0].Type == lexer.TokenString && strings.HasPrefix(value[0].Value, "$")
}

// callsDisk reports a call of disk, the one function the server takes as a value:
// it stores the text of the call.
func callsDisk(value []lexer.Token) bool {
	return len(value) > 2 && value[0].Value == "disk" && value[1].MatchOperatorValue("(") && closing(value[1:]) == len(value)-2
}

// closing is the index of the parenthesis that closes the one tokens start with,
// and -1 where none does.
func closing(tokens []lexer.Token) int {
	depth := 0
	for i, token := range tokens {
		depth = nested(depth, token)
		if depth == 0 {
			return i
		}
	}
	return -1
}

// nested is depth, the number of parentheses open before token, after it.
func nested(depth int, token lexer.Token) int {
	switch {
	case token.MatchOperatorValue("("):
		return depth + 1
	case token.MatchOperatorValue(")"):
		return max(depth-1, 0)
	}
	return depth
}

func significant(statement string) []lexer.Token {
	return lexer.Significant(statement, dialectlexer.Options(platform.ClickHouse))
}

// quotedReference returns the variable a string literal names when a reference
// is all it holds.
func quotedReference(token lexer.Token) (variable string, ok bool) {
	if token.Type != lexer.TokenString {
		return "", false
	}
	text, ok := chddl.Text(token.Value)
	if !ok {
		return "", false
	}
	return MeantReference(text)
}

// MeantReference returns the variable text means to refer to when a reference is
// all it holds, in braces or not and in any case. [rolepassword.Named] says
// whether it is one. A value of another spelling would store its own text, so a
// statement and every schema source refuse it.
func MeantReference(text string) (variable string, ok bool) {
	text = strings.TrimSpace(text)
	if name, braced := strings.CutPrefix(text, "${"); braced {
		text = "$" + strings.TrimSuffix(name, "}")
	}
	return rolepassword.ReferenceVariable(text)
}

// valuePositions reports the tokens that belong to a value of statement.
func valuePositions(statement string, tokens []lexer.Token) map[int]bool {
	positions := make(map[int]bool)
	for _, value := range valuesOf(statement, tokens) {
		for i := value.first; i <= value.last; i++ {
			positions[i] = true
		}
	}
	return positions
}

// keyValue is the text a statement gives to one key of a named collection.
type keyValue struct {
	// first and last are the tokens of the text, and start and end its offsets.
	first, last, start, end int
	// taken reports a value the server takes, in a statement that goes on as one
	// does after a value. Anything else reaches to the end of the statement.
	taken bool
}

// valuesOf returns the values of every statement of sql that starts CREATE or ALTER
// NAMED COLLECTION. tokens are the significant ones of sql.
func valuesOf(sql string, tokens []lexer.Token) []keyValue {
	var values []keyValue
	glued := gluedHashes(sql)
	for start := 0; start < len(tokens); {
		end, textEnd := start, len(sql)
		for end < len(tokens) && tokens[end].Type != lexer.TokenSemicolon {
			end++
		}
		if end < len(tokens) {
			textEnd = tokens[end].Start
		}
		if definesCollection(tokens[start:end]) {
			// startOf is the offset of a token, and the end of the statement after
			// its last one.
			startOf := func(token int) int {
				if token < end {
					return tokens[token].Start
				}
				return textEnd
			}
			for i := start; i < end; i++ {
				if !tokens[i].MatchOperatorValue("=") {
					continue
				}
				first := i + 1
				after := first + valueLength(tokens[first:end])
				text, hash := startOf(first), false
				if at := slices.IndexFunc(glued, func(offset int) bool { return offset > tokens[i].Start && offset < startOf(after) }); at >= 0 {
					text, hash = min(text, glued[at]), true
				}
				if hash || !takes(tokens[first:after]) || !goesOn(tokens[after:end]) {
					values = append(values, keyValue{first: first, last: end - 1, start: text, end: textEnd})
					break
				}
				values = append(values, keyValue{first: first, last: after - 1, start: text, end: tokens[after-1].End, taken: true})
				i = after - 1
			}
		}
		start = end + 1
	}
	return values
}

// valueLength is the number of tokens up to the next comma, DELETE, NOT or
// OVERRIDABLE that no parenthesis holds.
func valueLength(tokens []lexer.Token) int {
	depth := 0
	for i, token := range tokens {
		if depth == 0 && (token.MatchOperatorValue(",") || token.MatchIdentifierValue("DELETE") ||
			token.MatchIdentifierValue("NOT") || token.MatchIdentifierValue("OVERRIDABLE")) {
			return i
		}
		depth = nested(depth, token)
	}
	return len(tokens)
}

// goesOn reports whether tokens can follow a value: nothing, OVERRIDABLE or NOT
// OVERRIDABLE, and then the next key with its = or the keys to delete.
func goesOn(tokens []lexer.Token) bool {
	if len(tokens) > 1 && tokens[0].MatchIdentifierValue("NOT") && tokens[1].MatchIdentifierValue("OVERRIDABLE") {
		tokens = tokens[2:]
	} else if len(tokens) > 0 && tokens[0].MatchIdentifierValue("OVERRIDABLE") {
		tokens = tokens[1:]
	}
	switch {
	case len(tokens) == 0:
		return true
	case tokens[0].MatchOperatorValue(","):
		return len(tokens) > 2 && tokens[2].MatchOperatorValue("=")
	case tokens[0].MatchIdentifierValue("DELETE"):
		for i, token := range tokens[1:] {
			if token.MatchOperatorValue(",") != (i%2 == 1) {
				return false
			}
		}
		return len(tokens)%2 == 0
	}
	return false
}

// gluedHashes are the offsets of each # of sql that the lexer reads as the start of
// a comment and ClickHouse does not: a space or ! has to follow it there.
func gluedHashes(sql string) []int {
	var offsets []int
	lex := lexer.NewLexerWithOptions(sql, dialectlexer.Options(platform.ClickHouse))
	for token := lex.NextToken(); token.Type != lexer.TokenEOF; token = lex.NextToken() {
		if after, hash := strings.CutPrefix(token.Value, "#"); hash && token.Type == lexer.TokenComment &&
			!strings.HasPrefix(after, " ") && !strings.HasPrefix(after, "!") {
			offsets = append(offsets, token.Start)
		}
	}
	return offsets
}

// definesCollection reports a statement that creates a named collection or
// changes one.
func definesCollection(tokens []lexer.Token) bool {
	if len(tokens) == 0 || !tokens[0].MatchIdentifierValue("CREATE") && !tokens[0].MatchIdentifierValue("ALTER") {
		return false
	}
	rest := tokens[1:]
	if len(rest) > 1 && rest[0].MatchIdentifierValue("OR") && rest[1].MatchIdentifierValue("REPLACE") {
		rest = rest[2:]
	}
	return len(rest) > 1 && rest[0].MatchIdentifierValue("NAMED") && rest[1].MatchIdentifierValue("COLLECTION")
}
