// Package clientdelimiter recognizes a client delimiter directive, the MySQL
// client's `DELIMITER $$` line and Atlas's `-- atlas:delimiter $$` comment, and
// rewrites the script around one into ordinary semicolon-terminated SQL.
//
// core/sqlutil honors a directive when it splits a script. The recognizer is a
// package of its own so that a splitter for a language with no client
// delimiter refuses the same set of lines: a second copy of the rules would
// refuse a line the splitter does not honor, or let through a line it does.
// The rewrite is here beside it because the SQL parser reads the rewritten text
// and reports refusals against the written one, so it needs the mapping between
// the two, which the exported core/sqlutil function does not return.
package clientdelimiter

import "strings"

// Form is the spelling a directive was written in.
type Form uint8

const (
	// Client is the MySQL client's `DELIMITER $$`.
	Client Form = iota + 1
	// Atlas is Atlas's `-- atlas:delimiter $$`.
	Atlas
)

// Parse reports whether line is a delimiter directive, and returns the
// delimiter it selects and its form.
//
// A directive is alone on its line; surrounding whitespace is ignored. Both
// spellings are matched case-insensitively and need whitespace between the
// keyword and the delimiter. The delimiter may be wrapped in single or double
// quotes, which are stripped, and the escapes \n, \r and \t are expanded.
// The MySQL client takes the first argument and ignores trailing text. The
// Atlas form takes the rest of the line. A line naming no delimiter is not
// a directive.
func Parse(line string) (delimiter string, form Form, ok bool) {
	if delimiter, ok := parseAfter(line, "DELIMITER", Client); ok {
		return delimiter, Client, true
	}
	if delimiter, ok := parseAfter(line, "-- atlas:delimiter", Atlas); ok {
		return delimiter, Atlas, true
	}
	return "", 0, false
}

// parseAfter reads the delimiter that follows keyword at the start of line.
func parseAfter(line, keyword string, form Form) (string, bool) {
	trimmed := strings.TrimSpace(line)
	if len(trimmed) < len(keyword) || !strings.EqualFold(trimmed[:len(keyword)], keyword) {
		return "", false
	}
	if len(trimmed) > len(keyword) && !isBoundary(trimmed[len(keyword)]) {
		return "", false
	}

	delimiter := strings.TrimSpace(trimmed[len(keyword):])
	if delimiter == "" {
		return "", false
	}
	if form == Client {
		delimiter = clientArgument(delimiter)
	}
	delimiter = stripQuotes(delimiter)
	delimiter = strings.NewReplacer(`\n`, "\n", `\r`, "\r", `\t`, "\t").Replace(delimiter)
	return delimiter, true
}

// clientArgument keeps a quoted argument whole, even if it contains space.
func clientArgument(text string) string {
	if text[0] == '\'' || text[0] == '"' {
		if end := strings.IndexByte(text[1:], text[0]); end >= 0 {
			return text[:end+2]
		}
		return text
	}
	if end := strings.IndexAny(text, " \t\r\n"); end >= 0 {
		return text[:end]
	}
	return text
}

func isBoundary(ch byte) bool {
	switch ch {
	case ' ', '\t', '\n', '\r':
		return true
	default:
		return false
	}
}

func stripQuotes(delimiter string) string {
	if len(delimiter) < 2 {
		return delimiter
	}
	if delimiter[0] == delimiter[len(delimiter)-1] && (delimiter[0] == '\'' || delimiter[0] == '"') {
		return delimiter[1 : len(delimiter)-1]
	}
	return delimiter
}
