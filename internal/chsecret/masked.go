package chsecret

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/chengine"
	"ptah.run/internal/lexer"
)

// ErrMasked is what [RefuseMasked] wraps: a statement would store [Hidden] as a
// secret.
var ErrMasked = errors.New("a definition holds " + Hidden + " in place of a secret")

// RefuseMasked refuses the first of statements that creates, replaces or changes
// an object of ClickHouse with [Hidden] where a secret belongs, and names the
// object. The server takes the text for the secret: a table on PostgreSQL then
// logs in with it, and the next read hides it again, so nothing tells that the
// password is lost. It accepts every statement for another dialect.
//
// A declaration read from a server holds the text, and may be compared with an
// object that exists; only a statement that would write it is refused.
func RefuseMasked(dialect string, statements []string) error {
	for _, statement := range statements {
		if object := MaskedObject(dialect, statement); object != "" {
			return fmt.Errorf("%w: %s; ClickHouse shows the text instead of a password, a key or what an encryption function reads, "+
				"and would take it for the value; write the value in its place, or %s", ErrMasked, object, Hint)
		}
	}
	return nil
}

// MaskedObject names the object that statement, one of dialect, would write with
// [Hidden] in place of a secret, as "table pg", or returns "".
func MaskedObject(dialect, statement string) string {
	if platform.NormalizeDialect(dialect) != platform.ClickHouse {
		return ""
	}
	return masked(statement)
}

// masked names the object that statement would write with [Hidden] in place of a
// secret, or returns "".
func masked(statement string) string {
	if !strings.Contains(statement, Hidden) {
		return ""
	}
	tokens := chengine.Tokens(statement)
	if len(tokens) == 0 || !slices.ContainsFunc([]string{"CREATE", "REPLACE", "ATTACH", "ALTER"}, tokens[0].MatchIdentifierValue) {
		return ""
	}
	kind, name := objectNamed(tokens[1:])
	hidden := Hides(statement) || slices.ContainsFunc(settingsOf(tokens), hiddenLiteralToken)
	// The definition of these holds nothing but credentials and addresses, each
	// under a keyword of its own: PASSWORD '...', BY '...', password = '...'.
	if slices.Contains([]string{"dictionary", "named collection", "user"}, kind) {
		hidden = hidden || slices.ContainsFunc(tokens, hiddenLiteralToken)
	}
	if !hidden {
		return ""
	}
	return strings.TrimSpace(kind + " " + name)
}

// settingsOf returns the values of the secret settings in the SETTINGS lists of a
// statement.
func settingsOf(tokens []lexer.Token) []lexer.Token {
	var values []lexer.Token
	depth := -1
	for index := range tokens {
		depth = settingsDepth(tokens, index, depth)
		name, ok := identifier(tokens[index])
		if depth < 0 || !ok || !next(tokens, index, "=") || index+2 >= len(tokens) || tokens[index+2].Type != lexer.TokenString {
			continue
		}
		if value := strings.Trim(tokens[index+2].Value, "'"); namesSecret(name, value) || strings.Contains(value, "://"+Hidden+"@") {
			values = append(values, tokens[index+2])
		}
	}
	return values
}

func hiddenLiteralToken(token lexer.Token) bool {
	return token.Type == lexer.TokenString && strings.Contains(token.Value, Hidden)
}

// objectNamed reads the kind and the name of the object a statement names after
// its verb: "materialized view" and "app.v" for OR REPLACE MATERIALIZED VIEW IF
// NOT EXISTS app.v.
func objectNamed(tokens []lexer.Token) (kind, name string) {
	is := func(words ...string) bool {
		return len(tokens) > 0 && slices.ContainsFunc(words, tokens[0].MatchIdentifierValue)
	}
	var kinds []string
	for is("OR", "REPLACE", "MATERIALIZED", "LIVE", "WINDOW", "NAMED", "ROW", "TEMPORARY") {
		if !is("OR", "REPLACE") {
			kinds = append(kinds, strings.ToLower(tokens[0].Value))
		}
		tokens = tokens[1:]
	}
	if len(tokens) == 0 {
		return strings.Join(kinds, " "), ""
	}
	kind = strings.Join(append(kinds, strings.ToLower(tokens[0].Value)), " ")
	for tokens = tokens[1:]; is("IF", "NOT", "EXISTS"); {
		tokens = tokens[1:]
	}
	if len(tokens) == 0 {
		return kind, ""
	}
	return kind, nameAt(tokens)
}

// nameAt reads a name with the parts before it, without their quotes.
func nameAt(tokens []lexer.Token) string {
	parts := []string{strings.Trim(tokens[0].Value, "`\"")}
	for len(tokens) > 2 && tokens[1].MatchOperatorValue(".") {
		tokens = tokens[2:]
		parts = append(parts, strings.Trim(tokens[0].Value, "`\""))
	}
	return strings.Join(parts, ".")
}
