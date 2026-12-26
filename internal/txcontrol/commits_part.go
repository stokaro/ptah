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
//     read. A few of Oracle's own packages are known to change nothing;
//   - a DO whose block holds a COMMIT or a CALL, where the engine's services say
//     that it can (migratorext.Services.DoBlockCommits);
//   - an anonymous PL/SQL block that calls a routine, or that can fail after it
//     committed rows or ran a schema statement. A function that an expression of
//     the block calls is not read;
//   - an INSERT or an UPDATE with OR FAIL, which only SQLite has and which keeps
//     the rows before the one that broke a constraint;
//   - on an engine without transactions, a statement that keeps what it wrote
//     before it failed (migratorext.Services.PartialWrites), such as an INSERT of
//     several blocks on ClickHouse.
func CommitsPart(statement, dialect string) bool {
	if sqlserverbatch.Reads(dialect) {
		read, err := sqlserverbatch.Read(statement)
		return err != nil || sqlserverbatch.RunsSeveral(read)
	}
	options := dialectlexer.Options(dialect)
	tokens := significantTokens(statement, options)
	if len(tokens) == 0 {
		return false
	}
	services := builtin.Lookup(dialect)
	switch {
	case tokens[0].MatchIdentifierValue("CALL"):
		return services.ProcedureCommits && !callsHarmlessRoutine(tokens, dialect)
	case tokens[0].MatchIdentifierValue("DO"):
		return services.DoBlockCommits && commitsInDo.MatchString(statement)
	case HasBlocks(dialect):
		return blockCommitsPart(statement, options)
	case services.PartialWrites != nil:
		return services.PartialWrites.KeepsPart(tokens)
	default:
		return keepsRowsOnFailure(tokens)
	}
}

// commitsInDo matches a word in a DO block that ends a transaction or runs
// a procedure that may. A match in a literal or a comment refuses a retry that
// would have been safe, which is the direction to err in.
var commitsInDo = regexp.MustCompile(`(?i)\b(COMMIT|CALL)\b`)

// callsHarmlessRoutine reports a CALL of a PL/SQL routine that keeps nothing a
// second call would repeat (see [routineEffect]).
func callsHarmlessRoutine(tokens []lexer.Token, dialect string) bool {
	if !HasBlocks(dialect) {
		return false
	}
	name, ok := calledRoutine(tokens[1:])
	return ok && routineEffect(name) != effectUnknown
}

// keepsRowsOnFailure reports a statement that writes rows with OR FAIL. A VALUES
// list of one row has no row before the one that fails.
func keepsRowsOnFailure(tokens []lexer.Token) bool {
	fails := false
	lists, values, query := 0, false, false
	depth := 0
	for i, token := range tokens {
		switch {
		case token.MatchOperatorValue("("):
			if depth == 0 && values {
				lists++
			}
			depth++
		case token.MatchOperatorValue(")"):
			depth--
		case depth > 0:
		case token.MatchIdentifierValue("FAIL"):
			fails = fails || i > 1 && tokens[i-1].MatchIdentifierValue("OR") && matchesAny(tokens[i-2], "INSERT", "UPDATE")
		case token.MatchIdentifierValue("VALUES"):
			values = true
		case matchesAny(token, "SELECT", "UPDATE"):
			query = true
		}
	}
	return fails && (query || lists != 1)
}
