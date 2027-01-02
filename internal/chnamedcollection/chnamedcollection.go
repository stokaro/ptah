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
	positions := valuePositions(tokens)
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

// Literals are the tokens of sql that hold a value of a named collection: the
// literals after the = of a key in CREATE and ALTER NAMED COLLECTION. A
// reference to a variable is none.
func Literals(sql string) []lexer.Token {
	if !strings.Contains(strings.ToUpper(sql), "COLLECTION") {
		return nil
	}
	tokens := significant(sql)
	positions := valuePositions(tokens)
	var literals []lexer.Token
	for i, token := range tokens {
		if _, reference := rolepassword.Named(token.Value); positions[i] && !reference {
			literals = append(literals, token)
		}
	}
	return literals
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
// The server refuses the result where it refuses the statement: a value that is no
// literal, such as 'a' 'b' or an unquoted word, gets a text that is none either.
func WithoutValues(statement string) string {
	if !strings.Contains(strings.ToUpper(statement), "COLLECTION") {
		return statement
	}
	tokens := significant(statement)
	positions := valuePositions(tokens)
	var b strings.Builder
	last := 0
	for i := 0; i < len(tokens); i++ {
		if !positions[i] {
			continue
		}
		first := i
		for positions[i+1] {
			i++
		}
		b.WriteString(statement[last:tokens[first].Start] + standIn(tokens[first:i+1]))
		last = tokens[i].End
	}
	return b.String() + statement[last:]
}

// standIn is the text [WithoutValues] writes for one value.
func standIn(value []lexer.Token) string {
	text := spelled(value)
	_, reference := MeantReference(text)
	switch {
	case reference, literal.MatchString(text), isHeredoc(value), callsDisk(value):
		return "'value'"
	case len(value) == 1:
		return "value"
	}
	return strings.TrimSuffix(strings.Repeat("'value' ", len(value)), " ")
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

// valuePositions reports the tokens that stand where a statement that starts
// CREATE or ALTER NAMED COLLECTION gives a key its value: every token from the
// one after an = up to the next comma, DELETE, NOT, OVERRIDABLE or the end that no
// parenthesis holds. An unquoted secret may read as several tokens.
func valuePositions(tokens []lexer.Token) map[int]bool {
	positions := make(map[int]bool)
	for start := 0; start < len(tokens); {
		end := start
		for end < len(tokens) && tokens[end].Type != lexer.TokenSemicolon {
			end++
		}
		if definesCollection(tokens[start:end]) {
			inValue, depth := false, 0
			for i := start; i < end; i++ {
				token := tokens[i]
				depth = nested(depth, token)
				switch {
				case token.MatchOperatorValue("=") && !inValue:
					inValue = true
				case inValue && depth > 0:
					positions[i] = true
				case token.MatchOperatorValue(","), token.MatchIdentifierValue("DELETE"), token.MatchIdentifierValue("NOT"), token.MatchIdentifierValue("OVERRIDABLE"):
					inValue = false
				case inValue:
					positions[i] = true
				}
			}
		}
		start = end + 1
	}
	return positions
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
