// Package chsecret finds the secrets that ClickHouse SQL holds as literals: the
// password in ENGINE = MySQL('host', 'db', 't', 'user', 'password'), the secret
// key in s3('url', 'key', 'secret'), or a password setting of a RabbitMQ table.
//
// ClickHouse takes the credentials of an integration as arguments of its table
// engine or table function, so a schema that declares one can carry a password
// in the text of a table or a view. The server hides them in its own output,
// and the positions in [secretArguments] are the ones it hides, measured on
// 26.12 through system.query_log. A caller that publishes a schema asks [Find]
// before it does. SQL that passes no literal, such as one that names a named
// collection or a query parameter, holds no secret.
package chsecret

import (
	"regexp"
	"slices"
	"strings"

	"ptah.run/internal/chengine"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/lexer"
	"ptah.run/internal/secretmask"
)

// Hint says how to declare an integration without its credentials.
const Hint = "keep the credentials in a ClickHouse named collection on the server and name it in their place, " +
	"as in MySQL(my_collection, table = 't')"

// Find returns where sql holds a literal secret: the engine or table function
// it is an argument of, such as `MySQL(...)`, or the setting that holds it, such
// as `rabbitmq_password`. It returns "" when it finds none. The answer never
// repeats the secret.
//
// It knows the integrations of [secretArguments], and in the arguments of any
// known integration a named argument, a header and the credentials of an
// address. A literal in another place, such as a comparison with a column named
// password, is not reported.
func Find(sql string) string {
	tokens := chengine.Tokens(sql)
	settings := false
	for index, token := range tokens {
		settings = token.MatchIdentifierValue("SETTINGS") || settings && !endsSettings(token)
		if settings {
			if name := secretSetting(tokens, index); name != "" {
				return name
			}
		}
		name, ok := identifier(token)
		if !ok || !next(tokens, index, "(") {
			continue
		}
		position, known := secretArguments[strings.ToLower(name)]
		if !known {
			continue
		}
		arguments := split(tokens[index+2:])
		if slices.ContainsFunc(arguments, holdsSecret) || position != nil && isSecret(arguments, position(arguments)) {
			return name + "(...)"
		}
	}
	return ""
}

// argument is the tokens of one argument.
type argument []lexer.Token

// split returns the arguments of a call whose tokens follow its opening
// parenthesis, up to the closing one.
func split(tokens []lexer.Token) []argument {
	var arguments []argument
	var current argument
	depth := 0
	for _, token := range tokens {
		switch {
		case token.MatchOperatorValue("("), token.MatchOperatorValue("["):
			depth++
		case depth == 0 && token.MatchOperatorValue(")"):
			if len(current) > 0 {
				arguments = append(arguments, current)
			}
			return arguments
		case token.MatchOperatorValue(")"), token.MatchOperatorValue("]"):
			depth--
		case depth == 0 && isComma(token):
			arguments, current = append(arguments, current), nil
			continue
		}
		current = append(current, token)
	}
	return append(arguments, current)
}

func isComma(token lexer.Token) bool {
	return token.MatchOperatorValue(",")
}

// text returns the string an argument is, when it is one string literal.
func (a argument) text() (string, bool) {
	if len(a) != 1 || a[0].Type != lexer.TokenString || len(a[0].Value) < 2 {
		return "", false
	}
	return a[0].Value[1 : len(a[0].Value)-1], true
}

// textAt returns the string of arguments[index], or "".
func textAt(arguments []argument, index int) string {
	if index < 0 || index >= len(arguments) {
		return ""
	}
	text, _ := arguments[index].text()
	return text
}

// isSecret reports a string literal at index that holds something. An
// integration without a password is declared with an empty string.
func isSecret(arguments []argument, index int) bool {
	return textAt(arguments, index) != ""
}

// holdsSecret reports an argument that carries a secret whatever its position:
// a named one, `password = 'x'`, a header, `headers('Authorization' = 'x')`, and
// an address or a connection string with credentials in it.
func holdsSecret(a argument) bool {
	for index, token := range a {
		if token.Type != lexer.TokenString {
			continue
		}
		value := strings.Trim(token.Value, "'")
		if len(dburldisplay.Secrets(value)) > 0 || connectionSecret.MatchString(value) {
			return true
		}
		if index < 2 || value == "" || !a[index-1].MatchOperatorValue("=") {
			continue
		}
		name := strings.Trim(a[index-2].Value, "'`\"")
		if !strings.EqualFold(name, "access_key_id") && secretmask.IsSecretParameter(name, value) || slices.ContainsFunc(credentialHeaders, func(header string) bool {
			return strings.EqualFold(name, header)
		}) {
			return true
		}
	}
	return false
}

// credentialHeaders are the HTTP headers that hold a credential and whose name
// says nothing of a secret.
var credentialHeaders = []string{"Authorization", "Cookie", "Proxy-Authorization"}

// connectionSecret matches the secret of an Azure, JDBC or ODBC connection
// string.
var connectionSecret = regexp.MustCompile(`(?i)(?:^|[;?&])\s*(?:AccountKey|SharedAccessSignature|password|pwd)\s*=\s*[^;&\s]`)

// FindSettings returns the name of the setting that holds a literal secret in
// list, the settings as they stand after the SETTINGS keyword, or "".
func FindSettings(list string) string {
	return Find("SETTINGS " + list)
}

// secretSetting returns the name at index when it is a setting that holds a
// literal secret, `name = 'value'`. The caller says that index stands in a list
// of settings.
func secretSetting(tokens []lexer.Token, index int) string {
	name, ok := identifier(tokens[index])
	if !ok || !next(tokens, index, "=") || index+2 >= len(tokens) || tokens[index+2].Type != lexer.TokenString {
		return ""
	}
	if value := strings.Trim(tokens[index+2].Value, "'"); value == "" || !secretmask.IsSecretParameter(name, value) {
		return ""
	}
	return name
}

// endsSettings reports a token that a list of settings does not hold: the end of
// a subquery or a statement, or the clause that follows the list.
func endsSettings(token lexer.Token) bool {
	return token.MatchOperatorValue(")") || token.MatchOperatorValue(";") || token.Type == lexer.TokenSemicolon ||
		slices.ContainsFunc([]string{"AS", "COMMENT", "FORMAT", "SELECT"}, token.MatchIdentifierValue)
}

func identifier(token lexer.Token) (string, bool) {
	if token.Type != lexer.TokenIdentifier {
		return "", false
	}
	return strings.Trim(token.Value, "`\""), true
}

func next(tokens []lexer.Token, index int, operator string) bool {
	return index+1 < len(tokens) && tokens[index+1].MatchOperatorValue(operator)
}
