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

	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/plsqllabel"
	"ptah.run/internal/sqlsafety"
	"ptah.run/internal/sqlserverbatch"
)

// blocks are the blocks a dialect runs outside a routine.
type blocks struct{ plsql, compound bool }

var blocksByDialect = descriptortable.New(func(described descriptor.Dialect) blocks {
	return blocks{
		plsql:    described.Scripts.Bodies == descriptor.BodiesPLSQL,
		compound: slices.Contains(described.Grammar.Forms.Carriers, descriptor.CarrierCompound),
	}
})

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
// starts with BEGIN or DECLARE, after the labels it may have, is an anonymous
// block, which the migrator sends whole. The block controls transaction state when a statement in it does: a
// COMMIT, a ROLLBACK, a SAVEPOINT or a SET TRANSACTION where a statement
// starts, after a semicolon, a BEGIN, a THEN, an ELSE, a LOOP or a label, or
// an EXECUTE IMMEDIATE of a literal that controls it, read as the server
// reads it: a literal that holds an anonymous block is read as a block, and
// a q'[...]' literal is read like any other. A block controls it as well when
// it names a member of DBMS_TRANSACTION, the package whose procedures commit,
// roll back, set savepoints and set the transaction's mode, as does a CALL of
// one. The block itself does not: Oracle opens no transaction with BEGIN.
//
// On a dialect that runs a compound statement outside a routine, as MariaDB
// does, BEGIN NOT ATOMIC opens no transaction either. The statement, or an IF,
// a CASE or a loop on its own, controls transaction state when a statement in
// it does.
func Controls(statement, dialect string) bool {
	options := dialectlexer.Options(dialect)
	if options.ExecutableComments != lexer.ExecutableCommentsNone {
		statement = sqlsafety.SQLForAssessment(statement, dialect)
	}
	services := builtin.Lookup(dialect)
	if sqlserverbatch.Reads(dialect) {
		if read, err := sqlserverbatch.Read(statement); err == nil {
			return slices.ContainsFunc(sqlserverbatch.Leaves(read), func(leaf string) bool {
				return controls(leaf, options, services)
			})
		}
	}
	blocks := blocksByDialect.Get(dialect)
	if blocks.plsql {
		return plsqlControls(statement, options, services)
	}
	if blocks.compound {
		if tokens := significantTokens(statement, options); compoundStatement(tokens) {
			return compoundControls(tokens, services)
		}
	}
	return controls(statement, options, services)
}

// compoundStatement reports whether tokens are a compound statement's: a BEGIN
// that is not BEGIN alone or BEGIN WORK, or the first word of an IF, a CASE or
// a loop.
func compoundStatement(tokens []lexer.Token) bool {
	switch {
	case len(tokens) < 2:
		return false
	case tokens[0].MatchIdentifierValue("BEGIN"):
		return !tokens[1].MatchIdentifierValue("WORK") && tokens[1].Type != lexer.TokenSemicolon
	default:
		return matchesAny(tokens[0], "IF", "CASE", "LOOP", "WHILE", "REPEAT", "FOR")
	}
}

// compoundControls reports whether a compound statement holds a statement that
// controls transaction state. A BEGIN and an END in it are a block's.
func compoundControls(tokens []lexer.Token, services migratorext.Services) bool {
	for i := 1; i < len(tokens); i++ {
		if !startsBlockStatement(tokens[i-1]) && !matchesAny(tokens[i-1], "DO", "REPEAT", "ATOMIC") ||
			matchesAny(tokens[i], "BEGIN", "END") {
			continue
		}
		if isPrimary(tokens[i:], services) || setsTransaction(tokens[i:], services) {
			return true
		}
	}
	return false
}

// setsTransaction checks one SET statement, including the first statement
// of a compound body. A quoted MySQL system variable keeps its backticks.
func setsTransaction(tokens []lexer.Token, services migratorext.Services) bool {
	if !tokens[0].MatchIdentifierValue("SET") {
		return false
	}
	args := tokens[1:]
	if len(args) == 0 {
		return false
	}
	if matchesAny(args[0], "TRANSACTION", "IMPLICIT_TRANSACTIONS") ||
		services.SetOptionLists && setsImplicitTransactions(args) {
		return true
	}
	if matchesAny(args[0], "SESSION", "GLOBAL", "LOCAL") {
		if len(args) > 1 && args[1].MatchIdentifierValue("TRANSACTION") {
			return true
		}
		if len(args) > 3 && args[1].MatchIdentifierValue("CHARACTERISTICS") && args[2].MatchIdentifierValue("AS") && args[3].MatchIdentifierValue("TRANSACTION") {
			return true
		}
	}
	return services.AutocommitControl && assignsAutocommit(args)
}

// T-SQL accepts SET NOCOUNT, IMPLICIT_TRANSACTIONS ON. Read option
// names up to the shared switch, stopping at an assignment or expression.
func setsImplicitTransactions(args []lexer.Token) bool {
	found := false
	for len(args) >= 2 && args[0].Type == lexer.TokenIdentifier {
		found = found || args[0].MatchIdentifierValue("IMPLICIT_TRANSACTIONS")
		if args[1].Value != "," {
			return found && matchesAny(args[1], "ON", "OFF")
		}
		args = args[2:]
	}
	return false
}

// Only a target of SET changes the mode. @autocommit is a user variable,
// whereas @@autocommit and @@session.autocommit name the system variable.
func assignsAutocommit(args []lexer.Token) bool {
	depth := 0
	start := 0
	for i, token := range args {
		if token.Type == lexer.TokenSemicolon {
			return autocommitTarget(args[start:i])
		}
		switch token.Value {
		case "(":
			depth++
		case ")":
			depth--
		case ",":
			if depth == 0 {
				if autocommitTarget(args[start:i]) {
					return true
				}
				start = i + 1
			}
		}
	}
	return autocommitTarget(args[start:])
}

func autocommitTarget(tokens []lexer.Token) bool {
	if len(tokens) < 2 {
		return false
	}
	if matchesAny(tokens[0], "GLOBAL", "SESSION", "LOCAL", "PERSIST", "PERSIST_ONLY") {
		tokens = tokens[1:]
	} else if tokens[0].Value == "@" && tokens[1].Value == "@" {
		tokens = tokens[2:]
		if len(tokens) > 1 && tokens[1].Value == "." {
			tokens = tokens[2:]
		}
	}
	if len(tokens) < 2 || !matchesAny(tokens[0], "AUTOCOMMIT", "`autocommit`") {
		return false
	}
	return tokens[1].Value == "=" || tokens[1].Value == ":=" || tokens[1].Value == ":" && len(tokens) > 2 && tokens[2].Value == "="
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
// tokens, are an anonymous block's. Labels may stand before the block.
func anonymousBlock(tokens []lexer.Token) bool {
	tokens = plsqllabel.Skip(tokens)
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
	if len(tokens) < 3 || !tokens[0].MatchIdentifierValue("EXECUTE") || !tokens[1].MatchIdentifierValue("IMMEDIATE") {
		return false
	}
	executed := executedText(tokens[2:], options)
	return executed.literal && plsqlControls(executed.text, options, services)
}

// UnreadDynamicSQL names the construct through which an anonymous PL/SQL
// block, or a CALL, runs SQL text that [Controls] cannot read, and returns ""
// when it has none or dialect's bodies are not PL/SQL. The constructs are an
// EXECUTE IMMEDIATE of text computed when the block runs, and any member of
// DBMS_SQL, whose PARSE runs the text it is given. Whether such text commits
// is decided when the block runs, so a caller that owns the transaction
// refuses the block rather than reading it as harmless.
//
// An EXECUTE IMMEDIATE argument is read where its text can be: one string
// literal, or literals joined with ||, which [Controls] reads as the
// statement they spell. A concatenation with a variable or a call in it is
// read by its first word, where its first literal holds that word whole and
// the word cannot start transaction control, a block or a CALL: 'ALTER TABLE
// t DROP CONSTRAINT "' || name || '"' is an ALTER TABLE whatever the name.
// Any other argument, a variable alone among them, is computed. A literal
// that EXECUTE IMMEDIATE runs is read the same way, so a block inside it that
// runs computed text is named too. A stored routine's body is stored, not
// run, and is not read.
func UnreadDynamicSQL(statement, dialect string) string {
	if !HasBlocks(dialect) {
		return ""
	}
	return unreadDynamicSQL(statement, dialectlexer.Options(dialect))
}

// HasBlocks reports whether dialect's bodies are PL/SQL, whose anonymous
// blocks run dynamic SQL. [UnreadDynamicSQL] names nothing on any other.
func HasBlocks(dialect string) bool {
	return blocksByDialect.Get(dialect).plsql
}

// dynamicSQLPackage is the PL/SQL package that parses and runs SQL text
// given at run time.
const dynamicSQLPackage = "DBMS_SQL"

// unreadDynamicSQL is [UnreadDynamicSQL] for a statement of a PL/SQL dialect.
func unreadDynamicSQL(statement string, options lexer.Options) string {
	tokens := significantTokens(statement, options)
	if !anonymousBlock(tokens) && (len(tokens) == 0 || !tokens[0].MatchIdentifierValue("CALL")) {
		return ""
	}
	for i := range tokens {
		if plsqlName(tokens[i]) == dynamicSQLPackage && i+1 < len(tokens) && tokens[i+1].MatchOperatorValue(".") {
			return dynamicSQLPackage
		}
		if !tokens[i].MatchIdentifierValue("EXECUTE") || i+1 >= len(tokens) || !tokens[i+1].MatchIdentifierValue("IMMEDIATE") {
			continue
		}
		executed := executedText(tokens[i+2:], options)
		switch {
		case executed.literal:
			if construct := unreadDynamicSQL(executed.text, options); construct != "" {
				return construct
			}
		case !executed.leadingWordDecides(options):
			return "EXECUTE IMMEDIATE of a computed string"
		}
	}
	return ""
}

// executed is what the argument of an EXECUTE IMMEDIATE says about the text
// it runs: literal reports that the argument is string literals alone, joined
// with || where there are several, and text is what they spell. Otherwise
// text is the first literal's, where the argument starts with one, and empty
// where it does not.
type executed struct {
	text    string
	literal bool
}

// executedText reads tokens, the tokens after EXECUTE IMMEDIATE, up to the
// end of the argument: the statement's end, or a clause that binds values or
// receives results.
func executedText(tokens []lexer.Token, options lexer.Options) executed {
	var text strings.Builder
	literal := true
	// The lexer reads || as two | operators.
	for i := 0; ; i += 3 {
		if i >= len(tokens) || tokens[i].Type != lexer.TokenString || strings.HasPrefix(tokens[i].Value, `"`) {
			return executed{text: text.String()}
		}
		value, ok := lexer.StringValue(tokens[i].Value, options)
		if !ok {
			return executed{text: text.String()}
		}
		text.WriteString(value)
		if i+1 >= len(tokens) || tokens[i+1].Type == lexer.TokenSemicolon ||
			matchesAny(tokens[i+1], "INTO", "USING", "BULK", "RETURNING", "RETURN") {
			return executed{text: text.String(), literal: literal}
		}
		if i+2 >= len(tokens) || !tokens[i+1].MatchOperatorValue("|") || !tokens[i+2].MatchOperatorValue("|") ||
			tokens[i+1].End != tokens[i+2].Start {
			return executed{}
		}
		if i+3 < len(tokens) && tokens[i+3].Type != lexer.TokenString {
			// A variable or a call is joined to the literals before it, so
			// only their text is known.
			return executed{text: text.String()}
		}
	}
}

// controlStarts are the first words of the statements a computed text may
// spell that control transaction state, or that run further statements a
// first word cannot speak for: a block, a CALL, and SET, whose second word
// decides.
var controlStarts = []string{
	"COMMIT", "ROLLBACK", "SAVEPOINT", "ABORT", "END", "XA", "SAVE", "PREPARE", "RELEASE", "START",
	"SET", "BEGIN", "DECLARE", "CALL",
}

// leadingWordDecides reports whether the known start of a computed text
// holds its first word whole, followed by a space or a punctuation mark
// inside the literal, and that word cannot start a statement that controls
// transaction state.
func (e executed) leadingWordDecides(options lexer.Options) bool {
	tokens := significantTokens(e.text, options)
	if len(tokens) == 0 || tokens[0].Type != lexer.TokenIdentifier || tokens[0].End >= len(e.text) {
		return false
	}
	return !slices.ContainsFunc(controlStarts, tokens[0].MatchIdentifierValue)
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
	return isPrimary(tokens, services) || setsTransaction(tokens, services)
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

func matchesAny(token lexer.Token, keywords ...string) bool {
	return slices.ContainsFunc(keywords, token.MatchIdentifierValue)
}
