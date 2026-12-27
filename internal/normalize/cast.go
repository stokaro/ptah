package normalize

import "strings"

// maxTypeWords is the length of the longest name in multiWordTypes.
const maxTypeWords = 4

// CastEnd returns the position after the PostgreSQL cast that opens at
// value[start], where value[start:] begins with `::`. The type is one name,
// bare or quoted and with any schema before it, or one of the names SQL spells
// in several words, then its size or precision and its array brackets. Any
// other word after the name belongs to the expression around the cast: in
// `a::boolean THEN 1` the type is boolean, and in `n::text IS NULL` it is text.
//
// Where no type name follows the `::`, the position right after it is returned.
func CastEnd(value string, start int) int {
	at := skipSpaces(value, start+len("::"))
	end := qualifiedNameEnd(value, at)
	if end == at {
		return start + len("::")
	}
	words := []string{strings.ToLower(value[at:end])}
	for next := end; len(words) < maxTypeWords; {
		word := skipSpaces(value, next)
		wordEnd := bareNameEnd(value, word)
		if wordEnd == word {
			break
		}
		words = append(words, strings.ToLower(value[word:wordEnd]))
		next = wordEnd
		if multiWordTypes[strings.Join(words, " ")] {
			end = next
		}
	}
	end = modifierEnd(value, end)
	// timestamp(3) with time zone holds its precision between its words.
	for _, zone := range []string{"with time zone", "without time zone"} {
		if name := strings.ToLower(value[at:end]); !strings.HasPrefix(name, "time") || !strings.HasSuffix(name, ")") {
			break
		}
		if zoneEnd, ok := wordsEnd(value, end, zone); ok {
			end = zoneEnd
			break
		}
	}
	for {
		open := skipSpaces(value, end)
		if open >= len(value) || value[open] != '[' {
			return end
		}
		length := strings.IndexByte(value[open:], ']')
		if length < 0 {
			return end
		}
		end = open + length + 1
	}
}

// qualifiedNameEnd returns the position after the names joined by dots that
// start at value[at], each bare or in double quotes, and at where there is none.
func qualifiedNameEnd(value string, at int) int {
	end := nameEnd(value, at)
	for end > at && end < len(value) && value[end] == '.' {
		next := nameEnd(value, end+1)
		if next == end+1 {
			break
		}
		end = next
	}
	return end
}

// nameEnd returns the position after the one name at value[at], bare or in
// double quotes.
func nameEnd(value string, at int) int {
	if at < len(value) && value[at] == '"' {
		if end, closed := (Quoting{}).ClosingQuote(value, at); closed {
			return end + 1
		}
		return at
	}
	return bareNameEnd(value, at)
}

// bareNameEnd returns the position after the bare name at value[at], and at
// where a digit or no name starts there.
func bareNameEnd(value string, at int) int {
	end := at
	for end < len(value) && isIdentifierByte(value[end]) && (end > at || value[end] < '0' || value[end] > '9') {
		end++
	}
	return end
}

// modifierEnd returns the position after the parentheses that follow value[at],
// and at where none do or they do not close.
func modifierEnd(value string, at int) int {
	open := skipSpaces(value, at)
	if open >= len(value) || value[open] != '(' {
		return at
	}
	if closing := closingParenthesis(value, open); closing > open {
		return closing + 1
	}
	return at
}

// wordsEnd returns the position after words, which are separated by one space,
// where value holds them from at with any spacing and case.
func wordsEnd(value string, at int, words string) (int, bool) {
	for word := range strings.FieldsSeq(words) {
		at = skipSpaces(value, at)
		if len(value)-at < len(word) || !strings.EqualFold(value[at:at+len(word)], word) {
			return 0, false
		}
		at += len(word)
	}
	return at, true
}

// SameCastType reports whether two spellings of a cast's type name one type:
// the same name once the aliases of the built-in types are folded, with the
// same size and array brackets. A name without a schema matches the same name
// in any schema, because a server prints the schema of a type its search path
// does not reach and a declaration may leave it out.
func SameCastType(left, right string) bool {
	leftType, leftRead := readCastType(left)
	rightType, rightRead := readCastType(right)
	if !leftRead || !rightRead {
		return strings.TrimSpace(left) == strings.TrimSpace(right)
	}
	if strings.Contains(leftType.name, ".") != strings.Contains(rightType.name, ".") {
		leftType.name = leftType.name[strings.LastIndexByte(leftType.name, '.')+1:]
		rightType.name = rightType.name[strings.LastIndexByte(rightType.name, '.')+1:]
	}
	return leftType.canonical() == rightType.canonical()
}
