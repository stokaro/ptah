package typechange

import "strings"

// compositeNames are ClickHouse's types that hold values of other types side
// by side: a Map holds a key and a value, a Tuple a value of each element, and
// a Variant a value of one of its types.
var compositeNames = []string{"map", "tuple", "variant"}

// Element is one element of a composite type.
type Element struct {
	// Name is the name a Tuple gives the element, and empty where it gives
	// none.
	Name string
	// Type is the element's type.
	Type string
}

// Composite reads typ as a ClickHouse Map, Tuple or Variant, with what
// ClickHouse wraps a type in taken off: its name as typ writes it, and its
// elements in order. An element of more than one word outside parentheses
// reads as a name and a type, `a Decimal(8, 3)`, which is how ClickHouse reads
// a Tuple's element; a type of two words, such as DOUBLE PRECISION, reads that
// way too. It is false for any other type.
func Composite(typ string) (name string, elements []Element, ok bool) {
	inner := withoutWrappers(typ)
	for _, composite := range compositeNames {
		if !hasWrapper(inner, composite+"(") {
			continue
		}
		for _, part := range topLevelParts(inner[len(composite)+1:len(inner)-1], ',') {
			element := Element{Type: part}
			if words := topLevelParts(part, ' '); len(words) > 1 {
				element = Element{Name: words[0], Type: strings.Join(words[1:], " ")}
			}
			elements = append(elements, element)
		}
		return inner[:len(composite)], elements, true
	}
	return "", nil, false
}

// compositeOf is [Composite] with the name in lower case and the elements'
// types alone.
func compositeOf(raw string) (name string, types []string, ok bool) {
	written, elements, ok := Composite(raw)
	for _, element := range elements {
		types = append(types, element.Type)
	}
	return strings.ToLower(written), types, ok
}

// withoutWrappers takes ClickHouse's Nullable and LowCardinality off raw.
func withoutWrappers(raw string) string {
	inner := strings.TrimSpace(raw)
	for {
		switch {
		case hasWrapper(inner, "nullable("):
			inner = strings.TrimSpace(inner[len("nullable(") : len(inner)-1])
		case hasWrapper(inner, "lowcardinality("):
			inner = strings.TrimSpace(inner[len("lowcardinality(") : len(inner)-1])
		default:
			return inner
		}
	}
}

// topLevelParts divides text at each separator outside parentheses and
// single-quoted literals, and drops the parts that hold nothing.
func topLevelParts(text string, separator byte) []string {
	var parts []string
	depth, start, quoted := 0, 0, false
	for i := 0; i < len(text); i++ {
		switch b := text[i]; {
		case b == '\'':
			quoted = !quoted
		case quoted:
		case b == '(':
			depth++
		case b == ')':
			depth--
		case b == separator && depth == 0:
			parts = append(parts, text[start:i])
			start = i + 1
		}
	}
	parts = append(parts, text[start:])
	kept := parts[:0]
	for _, part := range parts {
		if strings.TrimSpace(part) != "" {
			kept = append(kept, strings.TrimSpace(part))
		}
	}
	return kept
}

// Reads reports whether this package reads the values of typ: a number whose
// size the spelling or the engine states, a temporal type, text, bytes, bits,
// an enum or a set, and an array, a ClickHouse wrapper or a composite of them.
// A change from or to a type it does not read, such as a boolean, a float of a
// size the engine does not state, MySQL's FLOAT(M,D), or a name it does not
// know, is one
// [Engine.Loses] cannot answer, which a caller must not take for a change that
// keeps every value.
func (e Engine) Reads(typ string) bool {
	read, _ := e.values(typ)
	return read
}

// HoldsDigits reports whether typ holds a number or a temporal value this
// package reads, alone, as an array's element or as an element of a
// composite: a type whose values a type change can round or cut.
func (e Engine) HoldsDigits(typ string) bool {
	_, digits := e.values(typ)
	return digits
}

// values reads typ for [Engine.Reads] and [Engine.HoldsDigits]. A composite is
// read where every element is, and holds digits where one element does.
func (e Engine) values(typ string) (read, digits bool) {
	element, _ := unwrappedType(e.Reading(typ))
	if _, elements, composite := compositeOf(element); composite {
		read = true
		for _, inner := range elements {
			elementRead, elementDigits := e.values(inner)
			read, digits = read && elementRead, digits || elementDigits
		}
		return read, digits
	}
	if _, temporal := parseTemporal(element); temporal {
		return true, true
	}
	s := parseSpec(element)
	if floatOfDigits(s) {
		return false, true
	}
	if _, number := numericOf(element, s, &e); number {
		return true, true
	}
	return s.kind == "string" || s.kind == "binary" || isBitType(s.name) || hasMembers(element), false
}
