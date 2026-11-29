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
	"strings"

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
// an EXECUTE IMMEDIATE of a literal that controls it, read as the server
// reads it: a literal that holds an anonymous block is read as a block, and
// a q'[...]' literal is read like any other. A block controls it as well when
// it names a member of DBMS_TRANSACTION, the package whose procedures commit,
// roll back, set savepoints and set the transaction's mode, as does a CALL of
// one. The block itself does not: Oracle opens no transaction with BEGIN.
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
		return plsqlControls(statement, options, services)
	}
	return controls(statement, options, services)
}

// plsqlControls is [Controls] for a statement of a dialect whose bodies are
// PL/SQL.
func plsqlControls(statement string, options lexer.Options, services migratorext.Services) bool {
	tokens := significantTokens(statement, options)
	switch {
	case anonymousBlock(tokens):
		return blockControls(tokens, options, services)
	case len(tokens) > 0 && tokens[0].MatchIdentifierValue("CALL"):
		return namesTransactionPackage(tokens)
	default:
		return controls(statement, options, services)
	}
}

// anonymousBlock reports whether tokens, a PL/SQL statement's significant
// tokens, are an anonymous block's.
func anonymousBlock(tokens []lexer.Token) bool {
	return len(tokens) > 0 && matchesAny(tokens[0], "BEGIN", "DECLARE")
}

// blockControls reports whether an anonymous PL/SQL block holds a statement
// that controls transaction state; see [Controls].
func blockControls(tokens []lexer.Token, options lexer.Options, services migratorext.Services) bool {
	if namesTransactionPackage(tokens) {
		return true
	}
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
// string literal that controls transaction state. The literal is a statement
// of the same dialect, so it is read as [Controls] reads one: one that holds
// an anonymous block controls it when a statement in the block does, not
// because it starts with BEGIN.
func executesControl(tokens []lexer.Token, options lexer.Options, services migratorext.Services) bool {
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("EXECUTE") || !tokens[1].MatchIdentifierValue("IMMEDIATE") ||
		tokens[2].Type != lexer.TokenString {
		return false
	}
	text, ok := lexer.StringValue(tokens[2].Value, options)
	return ok && plsqlControls(text, options, services)
}

// transactionPackage is the PL/SQL package whose procedures end, mark or set
// up a transaction: DBMS_TRANSACTION.COMMIT, ROLLBACK, ROLLBACK_SAVEPOINT,
// SAVEPOINT, READ_ONLY, USE_ROLLBACK_SEGMENT and the rest. Every member
// counts, the functions that read the transaction's identity among them,
// since LOCAL_TRANSACTION_ID(TRUE) opens one.
const transactionPackage = "DBMS_TRANSACTION"

// namesTransactionPackage reports whether tokens name a member of
// [transactionPackage], written as DBMS_TRANSACTION.member, with or without
// the SYS schema before it and in either quoting.
func namesTransactionPackage(tokens []lexer.Token) bool {
	for i := 0; i+1 < len(tokens); i++ {
		if plsqlName(tokens[i]) == transactionPackage && tokens[i+1].MatchOperatorValue(".") {
			return true
		}
	}
	return false
}

// plsqlName is the name a PL/SQL identifier token stands for: an unquoted one
// folded to upper case, a double-quoted one as written between its quotes,
// and "" for any other token.
func plsqlName(token lexer.Token) string {
	switch {
	case token.Type == lexer.TokenIdentifier:
		return strings.ToUpper(token.Value)
	case token.Type == lexer.TokenString && len(token.Value) >= 2 && strings.HasPrefix(token.Value, `"`) && strings.HasSuffix(token.Value, `"`):
		return strings.ReplaceAll(token.Value[1:len(token.Value)-1], `""`, `"`)
	default:
		return ""
	}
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
