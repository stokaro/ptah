// Package dumprestriction recognizes the `\restrict key` and `\unrestrict
// key` lines pg_dump writes around a plain dump, from its August 2025 minor
// releases on, 17.6 and 18 among them.
//
// Both lines are psql meta-commands. No server receives them and they declare
// nothing: the key only stops psql from running a meta-command that a
// malicious dump hides between them, and Ptah runs no meta-command at all.
// Two readers skip them: the DDL parser, which reads a dump as a schema, and
// the statement splitter in core/sqlutil, which cuts a migration into the
// statements the server receives. They share this predicate because a line one
// skips and the other sends is a dump that reads as a schema and then fails to
// run as a migration.
package dumprestriction

import "ptah.run/internal/lexer"

// Opens reports whether token opens a `\restrict` or `\unrestrict` line,
// where after is the lexer positioned just past token. after is a copy, so the
// caller's lexer does not move.
//
// A caller asks only at the start of a statement and skips the rest of the
// line, the key with it. Any other meta-command, such as `\connect app`, is
// not one, and neither is a restrict line inside a statement: the caller sends
// it on, and the parser or the server refuses it.
func Opens(token lexer.Token, after lexer.Lexer) bool {
	if !token.MatchOperatorValue(`\`) {
		return false
	}
	word := after.NextToken()
	return word.Type == lexer.TokenIdentifier && (word.Value == "restrict" || word.Value == "unrestrict")
}
