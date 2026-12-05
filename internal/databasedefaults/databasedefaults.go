// Package databasedefaults recognizes the statement a MySQL or MariaDB plan
// writes to change the defaults of a database: ALTER DATABASE, or ALTER
// SCHEMA, whose every clause sets the default character set or collation.
//
// A plan rehearsal on a dev database reads it to leave the statement out
// (internal/atlasschema). Such a statement changes nothing a rehearsal
// checks: the database keeps every table it holds as it is, and only a table
// created later without a character set of its own takes the new default.
// The rehearsal recreates the target's tables on a dev database whose own
// defaults are not the target's either way, and on a dev database the
// operator named the change would outlive the run, since no reset returns a
// database's defaults.
package databasedefaults

import (
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/lexer"
	"ptah.run/internal/sqlqualifier"
	"ptah.run/internal/sqlreach"
)

// planned answers whether a dialect's plan changes the defaults of a
// database: [descriptor.Comparison.ServerDatabases].
var planned = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Comparison.ServerDatabases
})

// Of reports whether statement, read as dialect reads it, is an ALTER
// DATABASE or ALTER SCHEMA that only sets the default character set or
// collation of database: one that names database, compared by its bytes once
// its quotes are taken off, or that names none and so changes the database
// the session selected, which a plan for one database runs in.
//
// A statement with any other clause, with a second statement after it, with
// a value that is neither a name nor a string, or naming another database is
// not one. Neither is any statement of a dialect whose plan changes no
// database's defaults.
func Of(statement, dialect, database string) bool {
	named, ok := change(statement, dialect)
	return ok && (named == "" || named == database)
}

// change is the database statement changes the defaults of, as [Of] reads
// it, "" where it names none, and whether it is such a statement.
func change(statement, dialect string) (database string, ok bool) {
	if !planned.Get(dialect) {
		return "", false
	}
	tokens := sqlreach.SignificantTokens(statement, sqlreach.DialectUsesBackslashEscapes(dialect), dialect)
	for len(tokens) > 0 && tokens[len(tokens)-1].Type == lexer.TokenSemicolon {
		tokens = tokens[:len(tokens)-1]
	}
	if len(tokens) < 3 || !sqlreach.IsKeyword(tokens[0], "ALTER") ||
		!sqlreach.IsKeyword(tokens[1], "DATABASE") && !sqlreach.IsKeyword(tokens[1], "SCHEMA") {
		return "", false
	}
	next := 2
	if tokens[next].Type == lexer.TokenIdentifier && clauseLength(tokens[next:]) == 0 {
		database = sqlqualifier.Name(tokens[next])
		next++
	}
	clauses := 0
	for next < len(tokens) {
		length := clauseLength(tokens[next:])
		if length == 0 {
			return "", false
		}
		next += length
		clauses++
	}
	if clauses == 0 {
		return "", false
	}
	return database, true
}

// clauseLength is the number of tokens the default character set or
// collation clause at the head of tokens takes, `[DEFAULT] {CHARACTER SET |
// CHARSET | COLLATE} [=] value`, and 0 where none starts there.
func clauseLength(tokens []lexer.Token) int {
	next := 0
	if next < len(tokens) && sqlreach.IsKeyword(tokens[next], "DEFAULT") {
		next++
	}
	switch {
	case next+1 < len(tokens) && sqlreach.IsKeyword(tokens[next], "CHARACTER") && sqlreach.IsKeyword(tokens[next+1], "SET"):
		next += 2
	case next < len(tokens) && (sqlreach.IsKeyword(tokens[next], "CHARSET") || sqlreach.IsKeyword(tokens[next], "COLLATE")):
		next++
	default:
		return 0
	}
	if next < len(tokens) && tokens[next].MatchOperatorValue("=") {
		next++
	}
	if next >= len(tokens) || tokens[next].Type != lexer.TokenIdentifier && tokens[next].Type != lexer.TokenString {
		return 0
	}
	return next + 1
}
