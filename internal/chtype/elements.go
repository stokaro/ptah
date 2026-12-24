package chtype

import (
	"strconv"
	"strings"
)

// HoldsNull reports whether a value of type t can hold NULL anywhere: t is
// Nullable(T) or LowCardinality(Nullable(T)), or an array, a map or a tuple
// holds such a type at any depth, as Array(Nullable(Int32)) and Tuple(a
// Nullable(Int32), b Int32) do. Measured on 26.3, the server answers `Sorting
// key contains nullable columns` for a key element of each of those types.
func HoldsNull(t string) bool {
	tokens := scan(t)
	for i := 0; i+1 < len(tokens); i++ {
		if tokens[i].kind == wordToken && strings.EqualFold(tokens[i].text, "Nullable") && tokens[i+1].is("(") {
			return true
		}
	}
	return false
}

// Access is one step that takes an element out of a value: a subscript in
// brackets, which reads an element of an array or the value of a map, or a
// tuple element named by its position, from 1, or by its name.
type Access struct {
	// Subscript reports a subscript in brackets, arr[1] or m['k'].
	Subscript bool
	// Position is the position of a tuple element, t.1 or tupleElement(t, 1).
	Position int
	// Name is the name of a tuple element, t.a or tupleElement(t, 'a').
	Name string
}

// ElementType returns the type of the element access takes out of a value of
// type t: T for a subscript of Array(T), V for a subscript of Map(K, V), and
// the type of the element of a tuple that access names. It reports false
// where t has no such element, or is a type it does not read.
func ElementType(t string, access Access) (string, bool) {
	family, arguments, ok := typeArguments(t)
	if !ok {
		return "", false
	}
	switch {
	case access.Subscript && strings.EqualFold(family, "Array") && len(arguments) == 1:
		return arguments[0], true
	case access.Subscript && strings.EqualFold(family, "Map") && len(arguments) == 2:
		return arguments[1], true
	case access.Subscript || !strings.EqualFold(family, "Tuple"):
		return "", false
	}
	for i, argument := range arguments {
		name, typ := tupleElement(argument)
		if access.Position == i+1 || (access.Name != "" && name == access.Name) {
			return typ, true
		}
	}
	return "", false
}

// Element is a named element of a Nested type.
type Element struct {
	// Name is the name of the element, without the quotes of a quoted name.
	Name string
	// Type is the type of one value of the element, as t writes it.
	Type string
}

// NestedElements returns the elements of t, a type written Nested(a A, b B),
// in their order. It reports false for any other type, and for a Nested with
// an element that has no name, which the server refuses. The name of the type
// is case-sensitive: measured on 26.12 and 24.10, nested(a String) is a syntax
// error.
func NestedElements(t string) ([]Element, bool) {
	family, arguments, ok := typeArguments(t)
	if !ok || family != "Nested" {
		return nil, false
	}
	elements := make([]Element, 0, len(arguments))
	for _, argument := range arguments {
		name, typ := tupleElement(argument)
		if name == "" || typ == "" {
			return nil, false
		}
		elements = append(elements, Element{Name: name, Type: typ})
	}
	return elements, true
}

// typeArguments splits a type written family(a, b, ...) into the family and
// the text of each argument, and reports false for a type without arguments.
func typeArguments(t string) (family string, arguments []string, ok bool) {
	t = strings.TrimSpace(t)
	open := strings.IndexByte(t, '(')
	if open <= 0 || !strings.HasSuffix(t, ")") {
		return "", nil, false
	}
	family = strings.TrimSpace(t[:open])
	depth, start := 0, open+1
	for i := open; i < len(t)-1; i++ {
		switch t[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 1 {
				arguments = append(arguments, strings.TrimSpace(t[start:i]))
				start = i + 1
			}
		case '\'', '`', '"':
			_, next := scanQuoted(t, i)
			i = next - 1
		}
	}
	return family, append(arguments, strings.TrimSpace(t[start:len(t)-1])), true
}

// tupleElement splits an element of a Tuple's arguments into its name and its
// type: `a Nullable(Int32)` is named a, and `Nullable(Int32)` has no name.
func tupleElement(argument string) (name, typ string) {
	tokens := scan(argument)
	if len(tokens) > 1 && (tokens[0].kind == wordToken || tokens[0].kind == identToken) && (tokens[1].kind == wordToken || tokens[1].kind == identToken) {
		return tokens[0].text, strings.TrimSpace(argument[tokens[0].end:])
	}
	return "", argument
}

// Position reads text, a tuple element position as a key writes it, such as
// the 1 of t.1, and reports false for anything else.
func Position(text string) (int, bool) {
	position, err := strconv.Atoi(text)
	return position, err == nil && position > 0
}
