// Package tsqlsignature compares the parameters and the result a SQL Server
// routine declares with the ones the catalog reports. A type has several names,
// and a header has words the server resolves before it stores them, so two
// texts can describe one signature. Its answers are for a comparison alone:
// nothing renders them.
package tsqlsignature

import (
	"slices"
	"strconv"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlservertype"
)

// SameParameters reports whether declared and held are one parameter list.
func SameParameters(declared, held string) bool {
	left, right := split(declared), split(held)
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if !sameParameter(left[i], right[i]) {
			return false
		}
	}
	return true
}

// SameResult reports whether declared and held are one result. A result that is
// no single type, `table` or `@r table (...)`, is compared by its words.
func SameResult(declared, held string) bool {
	left, right := words(declared), words(held)
	if sameWords(left, right) {
		return true
	}
	if len(left) == 0 || len(right) == 0 || left[0] == "@" || right[0] == "@" {
		return false
	}
	a, b := readType(left), readType(right)
	return len(a.rest) == 0 && len(b.rest) == 0 && a.same(b)
}

// words are the tokens of text without white space and comments.
func words(text string) []string {
	scanner := lexer.NewLexerWithOptions(text, dialectlexer.Options(platform.SQLServer))
	var found []string
	for token := scanner.NextToken(); token.Type != lexer.TokenEOF; token = scanner.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			found = append(found, token.Value)
		}
	}
	return found
}

// split is the parameters of a list, each as its words.
func split(list string) [][]string {
	var parameters [][]string
	depth, start := 0, 0
	tokens := words(list)
	for i, token := range tokens {
		switch token {
		case "(":
			depth++
		case ")":
			depth--
		case ",":
			if depth == 0 {
				parameters = append(parameters, tokens[start:i])
				start = i + 1
			}
		}
	}
	if start == len(tokens) {
		return parameters
	}
	return append(parameters, tokens[start:])
}

func sameParameter(left, right []string) bool {
	leftName, leftRest := name(left)
	rightName, rightRest := name(right)
	if !strings.EqualFold(leftName, rightName) {
		return false
	}
	a, b := readType(leftRest), readType(rightRest)
	return a.same(b) && sameWords(a.rest, b.rest)
}

// name splits the name of a parameter from what follows it, past the AS a
// procedure may write between them.
func name(parameter []string) (string, []string) {
	at := 1
	if len(parameter) > 1 && parameter[0] == "@" {
		at = 2
	}
	at = min(at, len(parameter))
	rest := parameter[at:]
	if len(rest) > 1 && strings.EqualFold(rest[0], "AS") {
		rest = rest[1:]
	}
	return strings.Join(parameter[:at], ""), rest
}

// signatureType is the type at the start of a declaration and what follows it.
type signatureType struct {
	schema, name string
	// bare says that the declaration names the type without a size.
	bare bool
	// rest is what a parameter states behind its type, OUTPUT as one word.
	rest []string
}

// modifiers are the words that end a parameter's type.
var modifiers = map[string]bool{"OUT": true, "OUTPUT": true, "READONLY": true, "NULL": true, "NOT": true, "=": true}

func readType(declaration []string) signatureType {
	at := 0
	var schema, spelled string
	if len(declaration) > 2 && declaration[1] == "." {
		schema, at = declaration[0], 2
	}
	for at < len(declaration) && declaration[at] != "(" && !modifiers[strings.ToUpper(declaration[at])] {
		spelled = strings.TrimSpace(spelled + " " + declaration[at])
		at++
	}
	if at < len(declaration) && declaration[at] == "(" {
		for at < len(declaration) {
			spelled += declaration[at]
			at++
			if declaration[at-1] == ")" {
				break
			}
		}
	}
	read := signatureType{schema: unquoted(schema), name: unquoted(spelled), bare: !strings.Contains(spelled, "("), rest: make([]string, 0, len(declaration)-at)}
	if strings.EqualFold(read.schema, "sys") {
		read.schema = ""
	}
	if read.schema == "" {
		read.name = stored(read.name)
	}
	for _, word := range declaration[at:] {
		if strings.EqualFold(word, "OUT") {
			word = "OUTPUT"
		}
		read.rest = append(read.rest, word)
	}
	return read
}

// same reports whether two types are one. A type written without its schema is
// the one the login resolves, which only the server knows, so it equals a type
// of the name in any schema.
func (t signatureType) same(other signatureType) bool {
	return strings.EqualFold(t.name, other.name) &&
		(t.schema == "" || other.schema == "" || strings.EqualFold(t.schema, other.schema))
}

// stored is the name the catalog gives a type of the server's own: a second name
// is the first, and what a bare name leaves out is written.
func stored(typeName string) string {
	resolved := sqlservertype.Stored(typeName)
	if length, bare := sqlservertype.BareLength(resolved); bare {
		return resolved + "(" + strconv.Itoa(length) + ")"
	}
	base, arguments, _ := strings.Cut(resolved, "(")
	arguments = strings.TrimSuffix(arguments, ")")
	switch base = strings.ToUpper(strings.TrimSpace(base)); base {
	case "INTEGER":
		return "INT"
	case "DECIMAL", "NUMERIC":
		if arguments == "" {
			arguments = "18"
		}
		if !strings.Contains(arguments, ",") {
			arguments += ",0"
		}
		return base + "(" + arguments + ")"
	case "DATETIME2", "DATETIMEOFFSET", "TIME":
		if arguments == "" {
			arguments = "7"
		}
		return base + "(" + arguments + ")"
	case "FLOAT", "DOUBLE PRECISION":
		return floating(arguments)
	}
	return resolved
}

// floating is the type of a float of the given number of mantissa bits: SQL
// Server keeps up to 24 as real and any other as float.
func floating(bits string) string {
	if len(bits) == 1 || len(bits) == 2 && bits <= "24" {
		return "REAL"
	}
	return "FLOAT"
}

func unquoted(name string) string {
	if len(name) > 1 && (name[0] == '[' && name[len(name)-1] == ']' || name[0] == '"' && name[len(name)-1] == '"') {
		closing := name[len(name)-1:]
		return strings.ReplaceAll(name[1:len(name)-1], closing+closing, closing)
	}
	return name
}

// sameWords reports whether two texts are one, word by word. A keyword and a
// name are one in any letter case. A string is not: DEFAULT 'a' and DEFAULT 'A'
// are two values. Neither is a name in quotes, whose case the author chose.
func sameWords(left, right []string) bool {
	return slices.EqualFunc(left, right, func(a, b string) bool {
		return a == b || !quoted(a) && !quoted(b) && strings.EqualFold(a, b)
	})
}

// quoted reports a string, a string with the N prefix, or a name in quotes.
func quoted(word string) bool {
	return strings.ContainsAny(word, `'"[`)
}

// Dropped is something a held signature states and a declared one leaves out.
type Dropped struct {
	// Parameter is the parameter's name as held, and empty for the result.
	Parameter string
	// Attribute is what is left out, such as OUTPUT or "the default 5".
	Attribute string
}

// DroppedParameters is what the parameters of held state and the ones of the
// same name in declared leave out: OUTPUT, READONLY, the default, the size of
// the type, and the CURSOR VARYING of a parameter declared as an int, the type
// the catalog gives a cursor. A parameter whose type changes in another way is a
// change of its own and is not among them.
func DroppedParameters(declared, held string) []Dropped {
	stated := make(map[string]signatureType)
	for _, parameter := range split(declared) {
		parameterName, rest := name(parameter)
		stated[strings.ToLower(parameterName)] = readType(rest)
	}
	var dropped []Dropped
	for _, parameter := range split(held) {
		parameterName, rest := name(parameter)
		before := readType(rest)
		after, found := stated[strings.ToLower(parameterName)]
		if !found {
			continue
		}
		for _, attribute := range before.leftOutBy(after) {
			dropped = append(dropped, Dropped{Parameter: parameterName, Attribute: attribute})
		}
	}
	return dropped
}

// DroppedResult is the result table of held, the columns a multi-statement
// function fills, where declared names no more than a table.
func DroppedResult(declared, held string) []Dropped {
	left, right := words(declared), words(held)
	if len(left) != 1 || !strings.EqualFold(left[0], "table") || len(right) == 0 || !strings.HasPrefix(right[0], "@") {
		return nil
	}
	return []Dropped{{Attribute: "its result table " + strings.TrimSpace(held)}}
}

// leftOutBy names what t states and after, the same parameter in another
// signature, does not.
func (t signatureType) leftOutBy(after signatureType) []string {
	var attributes []string
	if !t.same(after) {
		base, size, _ := strings.Cut(t.name, "(")
		afterBase, _, _ := strings.Cut(after.name, "(")
		switch {
		case strings.EqualFold(t.name, "CURSOR VARYING") && strings.EqualFold(after.name, "INT"):
			attributes = append(attributes, "CURSOR VARYING")
		case size != "" && after.bare && strings.EqualFold(base, afterBase):
			attributes = append(attributes, "the size ("+size)
		default:
			return nil
		}
	}
	value, others := defaultOf(t.rest)
	afterValue, afterOthers := defaultOf(after.rest)
	if value != "" && afterValue == "" {
		attributes = append(attributes, "the default "+value)
	}
	for _, word := range others {
		if !slices.ContainsFunc(afterOthers, func(other string) bool { return strings.EqualFold(word, other) }) {
			attributes = append(attributes, strings.ToUpper(word))
		}
	}
	return attributes
}

// defaultOf splits the default from the words behind a type, and returns the
// words beside it.
func defaultOf(rest []string) (value string, others []string) {
	at := slices.Index(rest, "=")
	if at < 0 {
		return "", rest
	}
	end := at + 1
	for end < len(rest) && !strings.EqualFold(rest[end], "OUTPUT") && !strings.EqualFold(rest[end], "READONLY") {
		end++
	}
	return strings.Join(rest[at+1:end], ""), slices.Concat(rest[:at], rest[end:])
}
