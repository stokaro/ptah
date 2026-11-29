// Package txcontrol says whether one SQL statement controls transaction state:
// opens, ends or marks a transaction, or changes how the session ends one.
//
// The migrator refuses such a statement in a migration body whenever it owns
// the transaction or checkpoints each statement itself, and migration lint
// reports the same statements before an apply does. Both read this one
// predicate, so the two cannot disagree about which statements count. It sits
// beside internal/migratorext rather than inside it because the engine
// differences it reads, such as whether BEGIN opens a block, come from the
// services in internal/migratorext/builtin, which import migratorext.
package txcontrol

import (
	"slices"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/sqlserverbatch"
)

// Controls reports whether statement, one statement of dialect's SQL, controls
// transaction state. Comments and whitespace do not count, and an empty
// statement controls nothing. A dialect the registry does not know is read
// with the generic grammar: BEGIN and END are transaction control there.
//
// Where an engine's BEGIN and END delimit a block, as on SQL Server, only
// BEGIN TRAN, BEGIN TRANSACTION and BEGIN DISTRIBUTED open a transaction, and
// the words BEGIN and END of a block are not control. Where an engine has an
// autocommit switch, as MySQL and MariaDB do, SET autocommit is control too.
//
// On a dialect whose text is T-SQL (sqlserverbatch.Reads), the migrator sends
// a BEGIN ... END block, a TRY block with its CATCH block, and an IF or a
// WHILE with what it runs as one statement, so the statement controls
// transaction state when any statement the server runs from it does, as
// sqlserverbatch.Leaves walks them: `BEGIN INSERT ...; COMMIT; END` and
// `IF @@TRANCOUNT > 0 COMMIT` are control. An EXEC of one string literal is
// read as the statements the literal holds, so `EXEC(N'COMMIT')` and
// `EXEC sp_executesql N'ROLLBACK'` are control; an EXEC of a variable, of a
// concatenation or of a procedure runs text the server computes, which is not
// read. A procedure body is stored, not run, so a COMMIT in it is not. Text
// whose statement boundaries the reader cannot find is read by its first
// words, as on any other engine: the migrator cuts such a batch at each
// semicolon, so each piece holds one statement.
//
// On a dialect whose bodies are PL/SQL, as Oracle's are, a statement that
// starts with BEGIN or DECLARE is an anonymous block, which the migrator sends
// whole. The block controls transaction state when a statement in it does: a
// COMMIT, a ROLLBACK, a SAVEPOINT or a SET TRANSACTION where a statement
// starts, after a semicolon, a BEGIN, a THEN, an ELSE, a LOOP or a label, or
// an EXECUTE IMMEDIATE of a literal that controls it. The block itself does
// not: Oracle opens no transaction with BEGIN.
func Controls(statement, dialect string) bool {
	options := dialectlexer.Options(dialect)
	services := builtin.Lookup(dialect)
	if sqlserverbatch.Reads(dialect) {
		if read, err := sqlserverbatch.Read(statement); err == nil {
			return slices.ContainsFunc(sqlserverbatch.Leaves(read), func(leaf string) bool {
				return controls(leaf, options, services)
			})
		}
	}
	if described, ok := platform.Lookup(dialect); ok && described.Scripts.Bodies == descriptor.BodiesPLSQL {
		if tokens := significantTokens(statement, options); anonymousBlock(tokens) {
			return blockControls(tokens, options, services)
		}
	}
	return controls(statement, options, services)
}

// anonymousBlock reports whether tokens, a PL/SQL statement's significant
// tokens, are an anonymous block's.
func anonymousBlock(tokens []lexer.Token) bool {
	return len(tokens) > 0 && matchesAny(tokens[0], "BEGIN", "DECLARE")
}

// blockControls reports whether an anonymous PL/SQL block holds a statement
// that controls transaction state; see [Controls].
func blockControls(tokens []lexer.Token, options lexer.Options, services migratorext.Services) bool {
	for i := 1; i < len(tokens); i++ {
		if !startsBlockStatement(tokens[i-1]) {
			continue
		}
		if matchesAny(tokens[i], "COMMIT", "ROLLBACK", "SAVEPOINT") {
			return true
		}
		if tokens[i].MatchIdentifierValue("SET") && i+1 < len(tokens) && tokens[i+1].MatchIdentifierValue("TRANSACTION") {
			return true
		}
		if executesControl(tokens[i:], options, services) {
			return true
		}
	}
	return false
}

// executesControl reports whether tokens start an EXECUTE IMMEDIATE of a
// string literal that controls transaction state.
func executesControl(tokens []lexer.Token, options lexer.Options, services migratorext.Services) bool {
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("EXECUTE") || !tokens[1].MatchIdentifierValue("IMMEDIATE") ||
		tokens[2].Type != lexer.TokenString {
		return false
	}
	text, ok := lexer.StringValue(tokens[2].Value, options)
	return ok && controls(text, options, services)
}

// startsBlockStatement reports whether a PL/SQL statement may start after
// previous: a semicolon, a BEGIN, a THEN, an ELSE, a LOOP, or the >> that
// closes a label, which the lexer may read as two > tokens.
func startsBlockStatement(previous lexer.Token) bool {
	return previous.Type == lexer.TokenSemicolon || matchesAny(previous, "BEGIN", "THEN", "ELSE", "LOOP") ||
		previous.MatchOperatorValue(">>") || previous.MatchOperatorValue(">")
}

// controls reports whether statement, read by its own words, controls
// transaction state.
func controls(statement string, options lexer.Options, services migratorext.Services) bool {
	tokens := significantTokens(statement, options)
	if len(tokens) == 0 {
		return false
	}
	return isPrimary(tokens, services) || isSet(statement, options, tokens, services)
}

// significantTokens tokenizes source and drops whitespace and comments.
func significantTokens(source string, options lexer.Options) []lexer.Token {
	lexr := lexer.NewLexerWithOptions(source, options)
	var tokens []lexer.Token
	for {
		token := lexr.NextToken()
		switch token.Type {
		case lexer.TokenEOF:
			return tokens
		case lexer.TokenWhitespace, lexer.TokenComment:
			continue
		default:
			tokens = append(tokens, token)
		}
	}
}

// isPrimary reports whether a statement opens, ends or marks a transaction.
func isPrimary(tokens []lexer.Token, services migratorext.Services) bool {
	first := tokens[0]
	if matchesAny(first, "COMMIT", "ROLLBACK", "SAVEPOINT", "ABORT") {
		return true
	}
	if first.MatchIdentifierValue("END") && !services.BlockBegin {
		return true
	}
	if first.MatchIdentifierValue("XA") {
		return true
	}
	if first.MatchIdentifierValue("SAVE") {
		return len(tokens) > 1 && matchesAny(tokens[1], "TRAN", "TRANSACTION")
	}
	if first.MatchIdentifierValue("PREPARE") {
		return len(tokens) > 1 && tokens[1].MatchIdentifierValue("TRANSACTION")
	}
	if first.MatchIdentifierValue("RELEASE") {
		return len(tokens) > 1 && tokens[1].MatchIdentifierValue("SAVEPOINT")
	}
	if first.MatchIdentifierValue("START") {
		return len(tokens) > 1 && tokens[1].MatchIdentifierValue("TRANSACTION")
	}
	if first.MatchIdentifierValue("BEGIN") {
		if !services.BlockBegin {
			return true
		}
		return len(tokens) > 1 && matchesAny(tokens[1], "TRAN", "TRANSACTION", "DISTRIBUTED")
	}
	return false
}

// isSet reports a SET statement that changes the transaction's characteristics
// or the session's autocommit mode.
func isSet(statement string, options lexer.Options, tokens []lexer.Token, services migratorext.Services) bool {
	if !tokens[0].MatchIdentifierValue("SET") {
		return false
	}
	if migratorext.ContainsIdentifierSequence(statement, options, "TRANSACTION") ||
		migratorext.ContainsIdentifierSequence(statement, options, "IMPLICIT_TRANSACTIONS") {
		return true
	}
	return services.AutocommitControl && migratorext.ContainsIdentifierSequence(statement, options, "AUTOCOMMIT")
}

func matchesAny(token lexer.Token, keywords ...string) bool {
	return slices.ContainsFunc(keywords, token.MatchIdentifierValue)
}
