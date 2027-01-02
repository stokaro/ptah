package chsecret

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/chddl"
	"ptah.run/internal/chnamedcollection"
	"ptah.run/internal/lexer"
)

// Hide returns sql with [Hidden] in place of each secret it holds as a literal,
// as the server writes such a definition: the literals [Find] finds, the
// arguments of an encryption function after its mode, and the values of a named
// collection. The host and the path of an address stay, but for one that is a
// value of a named collection.
//
// It is for a text about a statement, such as an error, and for a definition a
// server prints with a secret in it: 24.10 shows the password in
// url('http://user:password@host/'), which 26.12 hides. The result is not a
// statement to run, since ClickHouse takes '[HIDDEN]' for the password.
func Hide(sql string) string {
	var edits []edit
	for _, literal := range hiddenLiterals(sql) {
		edits = append(edits, edit{start: literal.Start, end: literal.End, text: "'" + withoutSecret(strings.Trim(literal.Value, "'")) + "'"})
	}
	for _, literal := range chnamedcollection.Literals(sql) {
		edits = append(edits, edit{start: literal.Start, end: literal.End, text: "'" + Hidden + "'"})
	}
	return apply(sql, edits)
}

// LoginDigests returns a digest of each address with a login that sql holds as a
// secret, in their order. [Hide] takes the login out, and the digest says whether
// a declared query has the same one.
func LoginDigests(sql string) []string {
	var digests []string
	for _, literal := range hiddenLiterals(sql) {
		text := strings.Trim(literal.Value, "'")
		if _, password, _ := credentialsOf(text); password != "" {
			digest := sha256.Sum256([]byte(text))
			digests = append(digests, hex.EncodeToString(digest[:]))
		}
	}
	return digests
}

// Values returns the secrets sql holds as literals, for a text that quotes one
// outside of the statement: what [Hide] takes out of sql, and of an address its
// password alone.
func Values(sql string) []string {
	var values []string
	for _, literal := range hiddenLiterals(sql) {
		text := strings.Trim(literal.Value, "'")
		if _, password, _ := credentialsOf(text); password != "" {
			text = password
		}
		values = append(values, text)
	}
	for _, literal := range chnamedcollection.Literals(sql) {
		written := strings.Trim(literal.Value, "'")
		values = append(values, written)
		if text, quoted := chddl.Text(literal.Value); quoted && text != written {
			values = append(values, text)
		}
	}
	return slices.DeleteFunc(values, func(text string) bool { return text == "" })
}

// Shown returns a statement for a text about it, and the secrets that are not in
// that text ([Hide], [Values]). A statement for another dialect than ClickHouse
// is returned as it is.
func Shown(dialect, statement string) (string, []string) {
	if !served(dialect) {
		return statement, nil
	}
	return Hide(statement), Values(statement)
}

// Cuttable returns the values of a named collection as statement spells them,
// quotes included. A syntax error of ClickHouse quotes the statement from the
// token it stopped at and cuts it, so the error can end inside one of them. A
// statement for another dialect than ClickHouse has none.
func Cuttable(dialect, statement string) []string {
	if !served(dialect) {
		return nil
	}
	var values []string
	for _, literal := range chnamedcollection.Literals(statement) {
		values = append(values, literal.Value)
	}
	return values
}

// served reports whether the package reads statements for dialect.
func served(dialect string) bool {
	return platform.NormalizeDialect(dialect) == platform.ClickHouse
}

// hiddenLiterals returns the literals of sql that hold a secret, each once.
func hiddenLiterals(sql string) []lexer.Token {
	var literals []lexer.Token
	for _, held := range secrets(sql, func([]lexer.Token, int) bool { return true }) {
		literals = append(literals, held.literal)
	}
	for _, c := range readCalls(sql) {
		if slices.Contains(encryptionFunctions, c.name) && len(c.arguments) > 1 {
			for _, given := range c.arguments[1:] {
				literals = append(literals, literalsOf(given)...)
			}
		}
	}
	slices.SortFunc(literals, func(a, b lexer.Token) int { return a.Start - b.Start })
	return slices.CompactFunc(literals, func(a, b lexer.Token) bool { return a.Start == b.Start })
}

// withoutSecret is text, the content of a literal, without its secret: an
// address keeps everything but its login, as in http://[HIDDEN]@host/path, and
// any other text is all secret.
func withoutSecret(text string) string {
	before, password, after := credentialsOf(text)
	if password == "" || carriesCredentials(before+after) {
		return Hidden
	}
	return before + Hidden + after
}

// credentialsOf cuts an address at its login: http://, the password, and
// @host/path. The password is empty where text is no address that holds one.
func credentialsOf(text string) (before, password, after string) {
	parsed, err := url.Parse(text)
	scheme, rest, isAddress := strings.Cut(text, "://")
	if err != nil || !isAddress || parsed.User == nil {
		return text, "", ""
	}
	authority := rest
	if end := strings.IndexAny(rest, "/?#"); end >= 0 {
		authority = rest[:end]
	}
	at := strings.LastIndex(authority, "@")
	_, password, _ = strings.Cut(authority[:max(at, 0)], ":")
	return scheme + "://", password, rest[max(at, 0):]
}
