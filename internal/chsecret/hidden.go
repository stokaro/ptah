package chsecret

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/chengine"
	"ptah.run/internal/lexer"
)

// Hidden is what ClickHouse writes in place of a secret in the definitions its
// catalog returns.
const Hidden = "[HIDDEN]"

// encryptionFunctions are the functions whose whole argument list after the
// mode is hidden behind one [Hidden]. Measured on 24.10 and 26.12,
// `encrypt('aes-256-ofb', s, 'key')` reads back as
// `encrypt('aes-256-ofb', '[HIDDEN]')`.
var encryptionFunctions = []string{"encrypt", "decrypt", "trydecrypt", "aes_encrypt_mysql", "aes_decrypt_mysql"}

// credentialCalls are the calls inside the arguments of an integration that hold
// its credentials, in lower case.
var credentialCalls = []string{"headers", "extra_credentials"}

// Hides reports whether sql, a definition as the catalog returns it, has a
// secret replaced with [Hidden]: in the arguments of an integration
// ([secretArguments]) or of an encryption function. The text is a string of its
// own anywhere else: replaceRegexpAll(email, '@.*', '[HIDDEN]') hides nothing.
func Hides(sql string) bool { return len(hiddenParts(sql)) > 0 }

// HidesOn is [Hides] for a definition of dialect. No server but ClickHouse writes
// the mark.
func HidesOn(dialect, sql string) bool {
	return platform.NormalizeDialect(dialect) == platform.ClickHouse && Hides(sql)
}

// hiddenParts says which parts of sql the server hides, each once, in the order
// they stand.
func hiddenParts(sql string) []hiddenPart {
	if !strings.Contains(sql, Hidden) {
		return nil
	}
	var parts []hiddenPart
	for _, c := range readCalls(sql) {
		if len(c.hidden()) == 0 {
			continue
		}
		part := hiddenPart{text: "the credential in " + c.written + "(...)", login: !slices.ContainsFunc(c.hidden(), func(i int) bool { return !hiddenLogin(c.arguments[i]) })}
		if slices.Contains(encryptionFunctions, c.name) {
			part = hiddenPart{text: "the arguments of " + c.written + "() after the mode, which are the value it reads, the key and the IV", encryption: true}
		}
		if !slices.Contains(parts, part) {
			parts = append(parts, part)
		}
	}
	return parts
}

// hiddenPart is one part of a definition the server hides.
type hiddenPart struct {
	text string
	// encryption reports the arguments of an encryption function, which are
	// hidden together with the value they read.
	encryption bool
	// login reports the login of an address and nothing else.
	login bool
}

// Reveal returns held, a definition as the catalog returns it, with each secret
// the server hides replaced by the text declared has in its place. The rest of
// held is not changed, so a comparison of the result with declared finds every
// other difference.
//
// The server hides a password, a key or the credentials of an address in the
// arguments of a call, so a hidden argument is matched with the argument of its
// name, or at its position, in the same call of declared: the calls of one
// function are paired in order, and only where both sides have as many of them.
// What has no such partner stays hidden. Nothing says whether the two secrets
// are the same.
func Reveal(held, declared string) string {
	if !Hides(held) {
		return held
	}
	have, want := readCalls(held), readCalls(declared)
	seen := make(map[string]int)
	var edits []edit
	for _, c := range have {
		position := seen[c.name]
		seen[c.name]++
		if c.count(have) != c.count(want) {
			continue
		}
		edits = append(edits, c.reveal(declared, nth(want, c.name, position))...)
	}
	return apply(held, edits)
}

// revealSettings is held, the settings of a table as the catalog returns them,
// with each hidden value replaced by the one declared gives the same setting:
// kafka_sasl_password = '[HIDDEN]' takes the password of the declaration. A
// setting declared leaves out stays hidden.
func revealSettings(held, declared string) string {
	have, want := settingValues(held), settingValues(declared)
	var edits []edit
	for name, hidden := range have {
		if stated, found := want[name]; found && strings.Contains(hidden.Value, Hidden) && fits(hidden.Value, stated.Value) {
			edits = append(edits, edit{start: hidden.Start, end: hidden.End, text: stated.Value})
		}
	}
	return apply(held, edits)
}

// hiddenSettings names the settings of list, the settings of a table as the
// catalog returns them, whose value the server hides: a password or a key as a
// whole, and the login of an address.
func hiddenSettings(list string) []string {
	var names []string
	for name, value := range settingValues(list) {
		text := strings.Trim(value.Value, "'")
		if text == Hidden && namesSecret(name, text) || strings.Contains(text, "://"+Hidden+"@") {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// settingValues returns the string each setting of list has, by its name.
func settingValues(list string) map[string]lexer.Token {
	tokens := chengine.Tokens(list)
	values := make(map[string]lexer.Token)
	for index, token := range tokens {
		name, ok := identifier(token)
		if ok && next(tokens, index, "=") && index+2 < len(tokens) && tokens[index+2].Type == lexer.TokenString {
			values[name] = tokens[index+2]
		}
	}
	return values
}

// WithStandIns returns query, a query as the catalog returns it, in a form that
// can be asked for its columns: the hidden arguments of an encryption are
// replaced by values of their type, which are not constant, so the server
// computes nothing. It reports false for a query with any other hidden secret.
// Asked with the mark in place of a password, the server connects with it.
func WithStandIns(query string) (string, bool) {
	var edits []edit
	for _, c := range readCalls(query) {
		for _, i := range c.hidden() {
			if !slices.Contains(encryptionFunctions, c.name) {
				return "", false
			}
			edits = append(edits, edit{start: c.arguments[i][0].Start, end: c.arguments[i][0].End, text: "toString(rand()), toString(rand())"})
		}
	}
	return apply(query, edits), true
}

// apply makes edits in text. A call can stand inside the argument of another
// one, so the edits are not in the order of the text.
func apply(text string, edits []edit) string {
	slices.SortFunc(edits, func(a, b edit) int { return cmp.Compare(b.start, a.start) })
	for _, change := range edits {
		text = text[:change.start] + change.text + text[change.end:]
	}
	return text
}

// edit replaces the bytes from start to end with text.
type edit struct {
	start, end int
	text       string
}

// call is one function call of a definition: its name in lower case and as it is
// written, and its arguments.
type call struct {
	name, written string
	arguments     []argument
}

// hidden returns the positions of the arguments of c that the server hides: the
// one it writes for everything after the mode of an encryption function, and a
// string that holds [Hidden] in an integration or its credentials.
func (c call) hidden() []int {
	if slices.Contains(encryptionFunctions, c.name) {
		if len(c.arguments) == 2 && whollyHidden(c.arguments[1]) {
			return []int{1}
		}
		return nil
	}
	if _, integration := secretArguments[c.name]; !integration && !slices.Contains(credentialCalls, c.name) {
		return nil
	}
	var positions []int
	for i, given := range c.arguments {
		if hiddenLiteral(given) {
			positions = append(positions, i)
		}
	}
	return positions
}

// count is the number of calls of c's function among calls.
func (c call) count(calls []call) int {
	count := 0
	for _, other := range calls {
		if other.name == c.name {
			count++
		}
	}
	return count
}

func nth(calls []call, name string, position int) call {
	for _, c := range calls {
		if c.name != name {
			continue
		}
		if position == 0 {
			return c
		}
		position--
	}
	return call{}
}

// reveal returns the edits that put the arguments of declared in place of the
// hidden ones of c. A server fills in arguments of its own, such as the format
// it finds for a file, so an argument is matched by its name where it has one,
// and by its position otherwise.
func (c call) reveal(declaredText string, declared call) []edit {
	var edits []edit
	for _, i := range c.hidden() {
		hidden := c.arguments[i]
		literal := hidden[len(hidden)-1]
		if slices.Contains(encryptionFunctions, c.name) {
			if tail := declared.arguments[min(i, len(declared.arguments)):]; len(tail) > 0 && len(tail[0]) > 0 && len(tail[len(tail)-1]) > 0 {
				last := tail[len(tail)-1]
				edits = append(edits, edit{start: literal.Start, end: literal.End, text: declaredText[tail[0][0].Start:last[len(last)-1].End]})
			}
			continue
		}
		stated := declared.partner(i, hidden)
		if len(stated) == 0 {
			continue
		}
		value := stated[len(stated)-1]
		if len(hidden) == 1 && whollyHidden(hidden) {
			edits = append(edits, edit{start: literal.Start, end: literal.End, text: declaredText[stated[0].Start:value.End]})
			continue
		}
		// `name = '[HIDDEN]'`, and an address with hidden credentials.
		if len(hidden) == len(stated) && value.Type == lexer.TokenString && fits(literal.Value, value.Value) {
			edits = append(edits, edit{start: literal.Start, end: literal.End, text: declaredText[value.Start:value.End]})
		}
	}
	return edits
}

// partner returns the argument of c that hidden, the argument at position of the
// same call as the server returns it, stands for, or nil.
func (c call) partner(position int, hidden argument) argument {
	if name := hidden.name(); name != "" {
		for _, given := range c.arguments {
			if strings.EqualFold(given.name(), name) {
				return given
			}
		}
		return nil
	}
	if position >= len(c.arguments) || c.arguments[position].name() != "" {
		return nil
	}
	return c.arguments[position]
}

// name is the name a named argument, secret_access_key = 'x', gives its value, or
// "".
func (a argument) name() string {
	if len(a) < 3 || !a[1].MatchOperatorValue("=") {
		return ""
	}
	return strings.Trim(a[0].Value, "'`\"")
}

// hiddenLiteral reports an argument that is, or ends in, a string that holds
// [Hidden].
func hiddenLiteral(a argument) bool {
	return len(a) > 0 && a[len(a)-1].Type == lexer.TokenString && strings.Contains(a[len(a)-1].Value, Hidden)
}

// hiddenLogin reports an address whose login is hidden.
func hiddenLogin(a argument) bool {
	return strings.Contains(a[len(a)-1].Value, "://"+Hidden+"@")
}

// whollyHidden reports an argument the server replaced as a whole.
func whollyHidden(a argument) bool {
	text, ok := a.text()
	return ok && text == Hidden
}

// fits reports whether literal is hidden with each [Hidden] replaced by some
// text.
func fits(hidden, literal string) bool {
	parts := strings.Split(hidden, Hidden)
	rest, ok := strings.CutPrefix(literal, parts[0])
	if !ok {
		return false
	}
	for _, part := range parts[1 : len(parts)-1] {
		_, after, found := strings.Cut(rest, part)
		if !found {
			return false
		}
		rest = after
	}
	return strings.HasSuffix(rest, parts[len(parts)-1])
}

// readCalls returns the function calls of sql in the order they open.
func readCalls(sql string) []call {
	tokens := chengine.Tokens(sql)
	var calls []call
	for index, token := range tokens {
		name, ok := identifier(token)
		if !ok || !next(tokens, index, "(") {
			continue
		}
		calls = append(calls, call{name: strings.ToLower(name), written: name, arguments: split(tokens[index+2:])})
	}
	return calls
}
