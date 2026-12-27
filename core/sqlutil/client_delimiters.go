package sqlutil

import (
	"ptah.run/internal/clientdelimiter"
)

// NormalizeClientDelimiters rewrites MySQL DELIMITER and Atlas delimiter
// directives into regular semicolon-terminated SQL: the directive lines are
// removed, and each statement terminated by the custom delimiter comes back
// terminated by a plain semicolon, so the splitters in this package see
// standard SQL. A custom delimiter that follows a semicolon — with nothing but
// whitespace between — is dropped rather than doubled, which is how `END;$$`
// becomes `END;`.
//
// A directive must be alone on its line, and on a line a statement could
// begin on: a line inside a quoted literal, a dollar-quoted body or a block
// comment is the text of that literal or comment, so a COMMENT or DEFAULT that
// holds a line reading `-- atlas:delimiter $$` reaches the server whole. A
// DELIMITER line inside an open statement, such as a column named delimiter, is
// part of that statement. This function reads literals with a backslash as an
// escape; the dialect-aware splitters in this package read them by the
// dialect's own rule. Both spellings are matched case-insensitively: `DELIMITER $$` (the MySQL client's form) and
// `-- atlas:delimiter $$`. The delimiter token may be wrapped in single or
// double quotes, which are stripped, and the escapes \n, \r and \t are
// expanded, so `-- atlas:delimiter \n\n` selects a blank line as the
// terminator. `DELIMITER ;` restores normal splitting.
//
// The MySQL form uses the first argument and the Atlas form uses the rest of
// the line. The Atlas form also recognizes a delimiter that reads as a comment,
// such as `-- end` alone on a line. String literals, quoted
// identifiers, comments and dollar-quoted bodies are otherwise passed through
// unchanged, so a delimiter spelled inside one of them is not rewritten.
func NormalizeClientDelimiters(input string) string {
	normalized, _ := clientdelimiter.Normalize(input)
	return normalized
}
