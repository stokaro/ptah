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
	"net/url"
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
// password, is not reported. sql is the text of a ClickHouse table engine or
// query: another engine may have a function of the same name.
func Find(sql string) string {
	return find(sql, func([]lexer.Token, int) bool { return true })
}

// FindTableFunction is [Find] for the calls that stand where a query names a
// table: after FROM, JOIN or IN.
func FindTableFunction(sql string) string {
	return find(sql, func(tokens []lexer.Token, index int) bool {
		return index > 0 && slices.ContainsFunc([]string{"FROM", "JOIN", "IN"}, tokens[index-1].MatchIdentifierValue)
	})
}

// find returns where the first secret stands that [secrets] finds, or "".
func find(sql string, counts func(tokens []lexer.Token, index int) bool) string {
	for _, held := range secrets(sql, counts) {
		return held.place
	}
	return ""
}

// secret is one literal that holds a secret, and the call or the setting it
// stands in.
type secret struct {
	place   string
	literal lexer.Token
}

// secrets reads the calls of sql that counts accepts, and its settings, and
// returns the secrets in them. A literal in the arguments of a call within a call
// is returned for each of the two.
func secrets(sql string, counts func(tokens []lexer.Token, index int) bool) []secret {
	tokens := chengine.Tokens(sql)
	var found []secret
	// depth counts the parentheses open in a list of settings, and is -1 outside
	// of one.
	depth := -1
	for index, token := range tokens {
		depth = settingsDepth(tokens, index, depth)
		if depth >= 0 {
			if name := secretSetting(tokens, index); name != "" {
				found = append(found, secret{place: name, literal: tokens[index+2]})
			}
		}
		name, ok := identifier(token)
		if !ok || !next(tokens, index, "(") || !counts(tokens, index) {
			continue
		}
		position, known := secretArguments[strings.ToLower(name)]
		if !known {
			continue
		}
		arguments := split(tokens[index+2:])
		var literals []lexer.Token
		for _, given := range arguments {
			literals = append(literals, secretsOf(given)...)
		}
		if position != nil {
			literals = append(literals, secretAt(arguments, position(arguments))...)
		}
		for _, literal := range literals {
			found = append(found, secret{place: name + "(...)", literal: literal})
		}
	}
	return found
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

// joins reports an argument that is a call with a string literal in it, such as
// concat('a', 'b'), and neither the headers nor the credentials a storage
// integration takes as calls of their own.
func (a argument) joins() bool {
	return next(a, 0, "(") && slices.ContainsFunc(a, holdsText) &&
		!slices.ContainsFunc([]string{"extra_credentials", "headers"}, a[0].MatchIdentifierValue)
}

// textAt returns the string of arguments[index], or "".
func textAt(arguments []argument, index int) string {
	if index < 0 || index >= len(arguments) {
		return ""
	}
	text, _ := arguments[index].text()
	return text
}

// secretAt returns the string literals of the argument at index that hold
// something: the password, or the parts of one that an expression such as
// concat('a', 'b') joins. An integration without a password is declared with an
// empty string.
func secretAt(arguments []argument, index int) []lexer.Token {
	if index < 0 || index >= len(arguments) {
		return nil
	}
	return literalsOf(arguments[index])
}

// literalsOf returns the string literals of tokens that hold something.
func literalsOf(tokens []lexer.Token) []lexer.Token {
	return slices.DeleteFunc(slices.Clone(tokens), func(token lexer.Token) bool { return !holdsText(token) })
}

// holdsText reports a string literal that is not empty.
func holdsText(token lexer.Token) bool {
	return token.Type == lexer.TokenString && strings.Trim(token.Value, "'") != ""
}

// secretsOf returns the literals of an argument that hold a secret whatever its
// position: a named one, `password = 'x'`, a header,
// `headers('Authorization' = 'x')`, and an address or a connection string with
// credentials in it.
func secretsOf(a argument) []lexer.Token {
	var found []lexer.Token
	for index, token := range a {
		if token.Type == lexer.TokenString && carriesCredentials(strings.Trim(token.Value, "'")) {
			found = append(found, token)
		}
		if index == 0 || !token.MatchOperatorValue("=") {
			continue
		}
		name := strings.Trim(a[index-1].Value, "'`\"")
		isHeader := slices.ContainsFunc(credentialHeaders, func(header string) bool { return strings.EqualFold(name, header) })
		for _, literal := range assigned(a[index+1:]) {
			if holdsText(literal) && (isHeader || namesSecret(name, strings.Trim(literal.Value, "'"))) {
				found = append(found, literal)
			}
		}
	}
	return found
}

// assigned is the value at the start of tokens: one token, or a call to its
// closing parenthesis.
func assigned(tokens []lexer.Token) []lexer.Token {
	if !next(tokens, 0, "(") {
		return tokens[:min(1, len(tokens))]
	}
	depth := 0
	for index, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			depth++
		case token.MatchOperatorValue(")"):
			depth--
			if depth == 0 {
				return tokens[:index+1]
			}
		}
	}
	return tokens
}

// carriesCredentials reports a string that is an address or a connection string
// with a password, a key or a token in it.
func carriesCredentials(value string) bool {
	if connectionSecret.MatchString(value) {
		return true
	}
	address := dburldisplay.SecretAddress(value)
	if address == "" {
		return false
	}
	parsed, err := url.Parse(address)
	if err != nil || parsed.Scheme == "" {
		return true
	}
	if _, hasPassword := parsed.User.Password(); hasPassword {
		return true
	}
	// The parameters are read as they are written: net/url leaves out one whose
	// value holds a "%" that starts no escape.
	return slices.ContainsFunc(strings.Split(parsed.RawQuery, "&"), func(parameter string) bool {
		name, value, _ := strings.Cut(parameter, "=")
		return namesSecret(name, value)
	})
}

// namesSecret reports a name whose value is a secret. It reads fewer names than
// [secretmask.IsSecretParameter], which hides a value where a word too many costs
// nothing: a push is refused here, and `?sort_key=id`, `?key=orders` and
// `rabbitmq_routing_key_list` name data by a key. access_key_id is the login of
// an S3 key pair.
func namesSecret(name, value string) bool {
	if strings.EqualFold(name, "access_key_id") || !secretmask.IsSecretParameter(name, value) {
		return false
	}
	withoutKey := strings.ReplaceAll(strings.ToLower(name), "key", "")
	return secretmask.IsSecretParameter(withoutKey, value) || secretKey.MatchString(name)
}

// secretKey matches the name of a key that opens something.
var secretKey = regexp.MustCompile(`(?i)(?:access|account|api|app|auth|client|encryption|license|master|private|secret|service|shared|signing|ssl|subscription)[ _.-]?key`)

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
	if value := strings.Trim(tokens[index+2].Value, "'"); value == "" || !namesSecret(name, value) && !carriesCredentials(value) {
		return ""
	}
	return name
}

// settingsDepth is how many parentheses are open in the list of settings that
// tokens[index] stands in, given that number for the token before it, and -1
// where it stands in none. A list starts at a SETTINGS that the name and the "="
// of a setting follow; a table or a column may be called settings too. It ends
// with the subquery or the statement around it, or at the clause that follows.
func settingsDepth(tokens []lexer.Token, index, depth int) int {
	token := tokens[index]
	switch {
	case depth < 0:
		if token.MatchIdentifierValue("SETTINGS") && next(tokens, index+1, "=") {
			return 0
		}
		return -1
	case token.MatchOperatorValue("("):
		return depth + 1
	case token.MatchOperatorValue(")"):
		return depth - 1
	case token.MatchOperatorValue(";"), token.Type == lexer.TokenSemicolon,
		slices.ContainsFunc([]string{"AS", "COMMENT", "FORMAT", "SELECT"}, token.MatchIdentifierValue):
		return -1
	}
	return depth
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
