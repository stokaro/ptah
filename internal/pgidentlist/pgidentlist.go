// Package pgidentlist splits a list of PostgreSQL identifiers the way the
// server's SplitIdentifierString does. Two readers need the rule: the
// qualified name inside a regclass constant, whose parts a dot separates, and
// the value of search_path, whose schemas a comma separates. One
// implementation serves both, so a quoted part keeps its case in each and an
// unquoted part folds the same way in each.
package pgidentlist

import "strings"

// Split reads text as a list of identifiers that separator divides, the way
// the server reads it: white space around each part is skipped, a part in
// double quotes keeps its case with each doubled quote read as one, and an
// unquoted part runs to the next separator or white space and folds its ASCII
// letters to lower case, as the server folds an unquoted name in a UTF-8
// database.
//
// Text that is empty or white space is an empty list, which the server
// accepts. Text with an empty part, an unterminated quote, or anything else
// between two parts is no list, and ok is false: the server refuses each of
// those.
func Split(text string, separator byte) (parts []string, ok bool) {
	rest := strings.TrimLeft(text, space)
	if rest == "" {
		return nil, true
	}
	for {
		read := unquotedPart
		if strings.HasPrefix(rest, `"`) {
			read = quotedPart
		}
		part, after, ok := read(rest, separator)
		if !ok {
			return nil, false
		}
		parts = append(parts, part)
		rest = strings.TrimLeft(after, space)
		switch {
		case rest == "":
			return parts, true
		case rest[0] == separator:
			rest = strings.TrimLeft(rest[1:], space)
		default:
			return nil, false
		}
	}
}

// quotedPart reads the double-quoted part rest starts with and returns it with
// each doubled quote read as one, and the text after its closing quote. An
// unterminated quote and an empty part are no part.
func quotedPart(rest string, _ byte) (part, after string, ok bool) {
	var b strings.Builder
	rest = rest[1:]
	for {
		end := strings.IndexByte(rest, '"')
		if end < 0 {
			return "", "", false
		}
		b.WriteString(rest[:end])
		rest = rest[end+1:]
		if !strings.HasPrefix(rest, `"`) {
			return b.String(), rest, b.Len() > 0
		}
		b.WriteByte('"')
		rest = rest[1:]
	}
}

// unquotedPart reads the unquoted part rest starts with, up to the next
// separator or white space, and returns it folded to lower case with the text
// after it. Text that starts with the separator is no part.
func unquotedPart(rest string, separator byte) (part, after string, ok bool) {
	end := strings.IndexAny(rest, string(separator)+space)
	if end < 0 {
		end = len(rest)
	}
	return FoldUnquoted(rest[:end]), rest[end:], end > 0
}

// space are the bytes PostgreSQL's scanner_isspace reads as white space.
const space = " \t\n\r\f\v"

// FoldUnquoted folds the ASCII letters of name to lower case and leaves every
// other byte as it is, as the server folds a name written without quotes in a
// UTF-8 database.
func FoldUnquoted(name string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, name)
}
