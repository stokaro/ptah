package chsecret

import (
	"cmp"
	"slices"
	"strings"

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

// Hides reports whether sql, a definition as the catalog returns it, has a
// secret replaced with [Hidden]: a string inside a call that holds the mark.
func Hides(sql string) bool {
	if !strings.Contains(sql, Hidden) {
		return false
	}
	return slices.ContainsFunc(readCalls(sql), func(c call) bool { return slices.ContainsFunc(c.arguments, hiddenLiteral) })
}

// Reveal returns held, a definition as the catalog returns it, with each secret
// the server hides replaced by the text declared has in its place. The rest of
// held is not changed, so a comparison of the result with declared finds every
// other difference.
//
// The server hides a password, a key or the credentials of an address in the
// arguments of a call, so a hidden argument is matched with the argument at its
// position in the same call of declared: the calls of one function are paired in
// order, and only where both sides have as many of them. What has no such
// partner stays hidden. Nothing says whether the two secrets are the same.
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
		edits = append(edits, c.reveal(held, declared, nth(want, c.name, position))...)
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
		for i, argument := range c.arguments {
			if !hiddenLiteral(argument) {
				continue
			}
			if i != len(c.arguments)-1 || !slices.Contains(encryptionFunctions, c.name) || !whollyHidden(argument) {
				return "", false
			}
			edits = append(edits, edit{start: argument[0].Start, end: argument[0].End, text: "toString(rand()), toString(rand())"})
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

// call is one function call of a definition: its name in lower case and its
// arguments.
type call struct {
	name      string
	arguments []argument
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
// hidden ones of c.
func (c call) reveal(heldText, declaredText string, declared call) []edit {
	last := len(c.arguments) - 1
	if last >= 0 && last < len(declared.arguments) && slices.Contains(encryptionFunctions, c.name) && whollyHidden(c.arguments[last]) {
		tail := declared.arguments[len(declared.arguments)-1]
		if len(declared.arguments[last]) == 0 || len(tail) == 0 {
			return nil
		}
		return []edit{{
			start: c.arguments[last][0].Start, end: c.arguments[last][0].End,
			text: declaredText[declared.arguments[last][0].Start:tail[len(tail)-1].End],
		}}
	}
	if len(c.arguments) != len(declared.arguments) {
		return nil
	}
	var edits []edit
	for i, hidden := range c.arguments {
		stated := declared.arguments[i]
		if !hiddenLiteral(hidden) || len(stated) == 0 {
			continue
		}
		literal, value := hidden[len(hidden)-1], stated[len(stated)-1]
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

// hiddenLiteral reports an argument that is, or ends in, a string that holds
// [Hidden].
func hiddenLiteral(a argument) bool {
	return len(a) > 0 && a[len(a)-1].Type == lexer.TokenString && strings.Contains(a[len(a)-1].Value, Hidden)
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
		calls = append(calls, call{name: strings.ToLower(name), arguments: split(tokens[index+2:])})
	}
	return calls
}
