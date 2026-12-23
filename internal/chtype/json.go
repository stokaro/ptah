package chtype

import (
	"slices"
	"strings"
)

// The arguments a JSON type takes that are not paths, spelled in the only case
// the server reads them in, each with the value the server leaves out when it
// prints the type.
var jsonDefaults = map[string]string{
	"max_dynamic_types": "32",
	"max_dynamic_paths": "1024",
}

// jsonArguments are the arguments of one JSON type, each kind apart.
type jsonArguments struct {
	parameters map[string]string
	typed      []typedPath
	skipped    []string
	regexps    []string
}

// typedPath is a path of a JSON type and the canonical tokens of its type.
type typedPath struct {
	path    string
	content []token
}

// resolveJSON replaces the argument list of every JSON type in tokens with the
// one the server prints; see [canonicalJSON]. An argument list it does not
// recognize is left as written.
func resolveJSON(tokens []token) []token {
	out := make([]token, 0, len(tokens))
	for i := 0; i < len(tokens); i++ {
		if tokens[i].kind == wordToken && strings.EqualFold(tokens[i].text, "JSON") && i+1 < len(tokens) && tokens[i+1].is("(") {
			if end := closingParen(tokens, i+1); end > 0 {
				if resolved, ok := canonicalJSON(tokens[i+2 : end]); ok {
					out = append(out, resolved...)
					i = end
					continue
				}
			}
		}
		out = append(out, tokens[i])
	}
	return out
}

// canonicalJSON writes a JSON type with the given arguments the way the server
// stores it, measured on 24.10.4, 26.3.83 and 26.12.4, which agree:
// max_dynamic_types, max_dynamic_paths, the typed paths by name, SKIP by name
// with each path once, and SKIP REGEXP by its text. A parameter at its default
// is left out, and so is an empty list, so JSON(max_dynamic_paths = 1024) is
// JSON. A path is one name whatever it was quoted as: `a`.`b`, `a.b` and a.b
// are the same path, and a.b[] is the path a.b.:`Array(JSON)`.
func canonicalJSON(arguments []token) ([]token, bool) {
	parsed, ok := parseJSONArguments(arguments)
	if !ok {
		return nil, false
	}
	var list [][]token
	for _, name := range []string{"max_dynamic_types", "max_dynamic_paths"} {
		if value, stated := parsed.parameters[name]; stated && value != jsonDefaults[name] {
			list = append(list, []token{word(name), punct("="), number(value)})
		}
	}
	slices.SortStableFunc(parsed.typed, func(a, b typedPath) int { return strings.Compare(a.path, b.path) })
	for _, typed := range parsed.typed {
		list = append(list, append([]token{{kind: identToken, text: typed.path}}, typed.content...))
	}
	slices.Sort(parsed.skipped)
	for _, path := range slices.Compact(parsed.skipped) {
		list = append(list, []token{word("SKIP"), {kind: identToken, text: path}})
	}
	slices.Sort(parsed.regexps)
	for _, regexp := range parsed.regexps {
		list = append(list, []token{word("SKIP"), word("REGEXP"), {kind: stringToken, text: regexp}})
	}
	if len(list) == 0 {
		return []token{word("JSON")}, true
	}
	return parenthesized("JSON", slices.Concat(separated(list)...)...), true
}

// separated puts a comma between the elements of list.
func separated(list [][]token) [][]token {
	out := make([][]token, 0, 2*len(list))
	for i, element := range list {
		if i > 0 {
			out = append(out, []token{punct(",")})
		}
		out = append(out, element)
	}
	return out
}

// parseJSONArguments reads the tokens between the parentheses of a JSON type.
func parseJSONArguments(tokens []token) (jsonArguments, bool) {
	parsed := jsonArguments{parameters: make(map[string]string)}
	if len(tokens) == 0 {
		return parsed, true
	}
	for _, argument := range splitArguments(tokens) {
		if !parsed.take(argument) {
			return jsonArguments{}, false
		}
	}
	return parsed, true
}

// take adds one argument, and reports false for one it does not recognize.
func (a *jsonArguments) take(argument []token) bool {
	if len(argument) == 0 {
		return false
	}
	first := argument[0]
	if _, known := jsonDefaults[first.text]; known && len(argument) == 3 && argument[1].is("=") && argument[2].kind == numberToken {
		a.parameters[first.text] = argument[2].text
		return true
	}
	if first.kind == wordToken && !first.quoted && strings.EqualFold(first.text, "SKIP") {
		return a.takeSkipped(argument[1:])
	}
	path, length, ok := jsonPath(argument)
	if !ok || length == len(argument) {
		return false
	}
	a.typed = append(a.typed, typedPath{path: path, content: canonicalTokens(argument[length:])})
	return true
}

// takeSkipped adds what follows SKIP: a path, or REGEXP and a string.
func (a *jsonArguments) takeSkipped(skipped []token) bool {
	if len(skipped) == 2 && strings.EqualFold(skipped[0].text, "REGEXP") && skipped[1].kind == stringToken {
		a.regexps = append(a.regexps, skipped[1].text)
		return true
	}
	path, length, ok := jsonPath(skipped)
	if !ok || length != len(skipped) {
		return false
	}
	a.skipped = append(a.skipped, path)
	return true
}

// jsonPath reads the path tokens start with, as one name, and how many tokens
// it took. Each part is a name, and [] after one names the array it holds.
func jsonPath(tokens []token) (path string, length int, ok bool) {
	var b strings.Builder
	for i := 0; i < len(tokens); {
		if tokens[i].kind != wordToken && tokens[i].kind != identToken {
			return "", 0, false
		}
		b.WriteString(tokens[i].text)
		i++
		for i+1 < len(tokens) && tokens[i].is("[") && tokens[i+1].is("]") {
			b.WriteString(".:`Array(JSON)`")
			i += 2
		}
		if i >= len(tokens) || !tokens[i].is(".") {
			return b.String(), i, true
		}
		b.WriteByte('.')
		i++
	}
	return "", 0, false
}

// splitArguments splits tokens at the commas outside any parentheses.
func splitArguments(tokens []token) [][]token {
	var arguments [][]token
	depth, start := 0, 0
	for i, tok := range tokens {
		switch {
		case tok.is("("):
			depth++
		case tok.is(")"):
			depth--
		case tok.is(",") && depth == 0:
			arguments = append(arguments, tokens[start:i])
			start = i + 1
		}
	}
	return append(arguments, tokens[start:])
}

// IsJSON reports whether t is ClickHouse's JSON type, with or without
// arguments, and not a type that holds one.
func IsJSON(t string) bool {
	tokens := scan(t)
	bare := len(tokens) == 1 && tokens[0].kind == wordToken && strings.EqualFold(tokens[0].text, "JSON")
	return bare || isWrapper(tokens, "JSON")
}

// NarrowsJSON reports whether a column of the JSON type held loses or converts
// a value when its type becomes the JSON type declared: declared skips a path
// or a pattern that held does not, or gives a path a type that held does not
// give it. Measured on 26.12.4, {"b":1} is {} under JSON(SKIP b), and
// {"b":"1"} under JSON(b String). The limits max_dynamic_paths and
// max_dynamic_types change how a document is stored and not what it holds. It
// is false where either type is not JSON, and true where either has an argument
// this package does not recognize, so a caller asks about two types that differ.
func NarrowsJSON(held, declared string) bool {
	if !IsJSON(held) || !IsJSON(declared) {
		return false
	}
	old, heldOK := jsonArgumentsOf(held)
	updated, declaredOK := jsonArgumentsOf(declared)
	if !heldOK || !declaredOK {
		return true
	}
	added := func(from, to []string) bool {
		return slices.ContainsFunc(to, func(argument string) bool { return !slices.Contains(from, argument) })
	}
	retyped := slices.ContainsFunc(updated.typed, func(typed typedPath) bool {
		return !slices.ContainsFunc(old.typed, func(other typedPath) bool {
			return other.path == typed.path && join(other.content) == join(typed.content)
		})
	})
	return retyped || added(old.skipped, updated.skipped) || added(old.regexps, updated.regexps)
}

// jsonArgumentsOf reads the arguments of t, a JSON type, and answers false for
// one this package does not recognize.
func jsonArgumentsOf(t string) (jsonArguments, bool) {
	tokens := scan(t)
	if len(tokens) == 1 {
		return jsonArguments{}, true
	}
	return parseJSONArguments(tokens[2 : len(tokens)-1])
}
