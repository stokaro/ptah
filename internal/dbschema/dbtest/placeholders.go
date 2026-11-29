package dbtest

import (
	"database/sql/driver"
	"fmt"
	"regexp"
	"strings"
)

// numberedPlaceholder is the PostgreSQL spelling of a placeholder. A query
// that holds one numbers its binds, and a ? in it is an operator.
var numberedPlaceholder = regexp.MustCompile(`\$[0-9]`)

// checkBinds refuses a query whose ? placeholders and arguments differ in
// number, with the error database/sql returns for it through
// go-sql-driver/mysql, which reports the count the server parsed. The fake
// connection answers a query without a prepared statement, so database/sql
// never asks it to count, and without this check a query that binds a value
// too few times passes every test and fails on the server: `sql: expected 3
// arguments, got 2`. A query with no ? placeholder, or one that numbers its
// placeholders, is not checked.
func checkBinds(query string, args []driver.NamedValue) error {
	if numberedPlaceholder.MatchString(query) {
		return nil
	}
	if n := questionMarks(query); n > 0 && n != len(args) {
		return fmt.Errorf("sql: expected %d arguments, got %d", n, len(args))
	}
	return nil
}

// questionMarks counts the ? placeholders of a MySQL-family query: each ?
// outside a quoted string, a quoted identifier and a comment.
func questionMarks(query string) int {
	count := 0
	for i := 0; i < len(query); i++ {
		switch {
		case query[i] == '\'' || query[i] == '"' || query[i] == '`':
			i = closingQuote(query, i)
		case strings.HasPrefix(query[i:], "/*"):
			end := strings.Index(query[i+2:], "*/")
			if end < 0 {
				return count
			}
			i += end + 3
		case query[i] == '#' || strings.HasPrefix(query[i:], "-- "):
			end := strings.IndexByte(query[i:], '\n')
			if end < 0 {
				return count
			}
			i += end
		case query[i] == '?':
			count++
		}
	}
	return count
}

// closingQuote is the index of the quote that closes the one at open, or the
// end of query. A backslash escapes the next byte in a string; a quote written
// twice closes the quoted text and opens it again, which counts the same.
func closingQuote(query string, open int) int {
	quote := query[open]
	for i := open + 1; i < len(query); i++ {
		switch {
		case query[i] == '\\' && quote != '`':
			i++
		case query[i] == quote:
			return i
		}
	}
	return len(query)
}
