package txcontrol

import (
	"regexp"

	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/sqlserverbatch"
)

// CommitsPart reports whether statement, one statement of dialect's SQL that
// runs outside a transaction, can commit part of its work and then fail. Such
// a statement cannot run again safely after a failure, because it repeats what
// committed. Any other statement runs whole or not at all.
//
// These statements can:
//
//   - on T-SQL, one that runs several (sqlserverbatch.RunsSeveral), and text the
//     reader cannot read, since what it runs is not established;
//   - a CALL where the engine's services say that a procedure commits on its
//     own (migratorext.Services.ProcedureCommits). MySQL and MariaDB commit
//     each statement of the procedure, and a PostgreSQL or Oracle procedure may
//     hold a COMMIT. The procedure's body is not in the migration, so it is not
//     read;
//   - on the same engines, a DO whose block holds a COMMIT or a CALL;
//   - an anonymous PL/SQL block that runs a schema statement, before which
//     Oracle commits, or SQL that Ptah cannot read ([UnreadDynamicSQL]). A
//     routine that a block calls is not read.
func CommitsPart(statement, dialect string) bool {
	if sqlserverbatch.Reads(dialect) {
		read, err := sqlserverbatch.Read(statement)
		return err != nil || sqlserverbatch.RunsSeveral(read)
	}
	if !builtin.Lookup(dialect).ProcedureCommits {
		return false
	}
	options := dialectlexer.Options(dialect)
	tokens := significantTokens(statement, options)
	switch {
	case len(tokens) == 0:
		return false
	case tokens[0].MatchIdentifierValue("CALL"):
		return true
	case tokens[0].MatchIdentifierValue("DO"):
		return commitsInDo.MatchString(statement)
	default:
		return HasBlocks(dialect) && blockCommitsPart(statement, options)
	}
}

// commitsInDo matches a word in a DO block that ends a transaction or runs
// a procedure that may. A match in a literal or a comment refuses a retry that
// would have been safe, which is the direction to err in.
var commitsInDo = regexp.MustCompile(`(?i)\b(COMMIT|CALL)\b`)

// blockCommitsPart is [CommitsPart] for a statement of a PL/SQL dialect.
func blockCommitsPart(statement string, options lexer.Options) bool {
	tokens := significantTokens(statement, options)
	if !anonymousBlock(tokens) {
		return false
	}
	if unreadDynamicSQL(statement, options) != "" {
		return true
	}
	for i := 0; i+2 < len(tokens); i++ {
		if tokens[i].MatchIdentifierValue("EXECUTE") && tokens[i+1].MatchIdentifierValue("IMMEDIATE") &&
			runCommits(executedText(tokens[i+2:], options).text, options) {
			return true
		}
	}
	return false
}

// runCommits reports whether text, which an EXECUTE IMMEDIATE runs, commits
// what ran before it: any statement but one that reads or writes rows or sets
// the session.
func runCommits(text string, options lexer.Options) bool {
	tokens := significantTokens(text, options)
	switch {
	case len(tokens) == 0, matchesAny(tokens[0], "INSERT", "UPDATE", "DELETE", "MERGE", "SELECT", "WITH", "LOCK", "SET"):
		return false
	case anonymousBlock(tokens):
		return blockCommitsPart(text, options)
	default:
		return len(tokens) < 2 || !tokens[0].MatchIdentifierValue("ALTER") || !tokens[1].MatchIdentifierValue("SESSION")
	}
}
