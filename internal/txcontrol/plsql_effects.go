package txcontrol

import (
	"slices"

	"ptah.run/internal/lexer"
)

// blockEffect is what one statement of a PL/SQL block does to the database, as
// far as a failure of the block needs to know.
type blockEffect uint8

const (
	// effectNone is a statement whose work nobody has to undo, or none.
	effectNone blockEffect = iota
	// effectWrite writes rows, which the server takes back with a block that
	// fails, unless something committed them first.
	effectWrite
	// effectCommit is a COMMIT: it keeps the rows written before it.
	effectCommit
	// effectStatistics commits like a COMMIT and can then fail. What it does
	// itself can run again.
	effectStatistics
	// effectSchema is one schema statement. The server commits before it, runs
	// it whole or not at all, and keeps it.
	effectSchema
	// effectUnknown may do any of that, any number of times: a stored routine,
	// whose body is not in the migration, or SQL that Ptah cannot read.
	effectUnknown
)

// The packages whose routines change nothing a second run would repeat.
// DBMS_STATS gathers statistics again, but commits what ran before it.
var (
	harmlessPackages  = []string{"DBMS_OUTPUT", "DBMS_APPLICATION_INFO", "DBMS_SESSION", "DBMS_LOCK", "DBMS_RANDOM"}
	statisticsPackage = "DBMS_STATS"
	raisesError       = "RAISE_APPLICATION_ERROR"
)

// routineEffect is what a call of the routine name does, where name holds the
// parts of the name as [plsqlName] reads them.
func routineEffect(name []string) blockEffect {
	if len(name) > 1 && name[0] == "SYS" {
		name = name[1:]
	}
	switch {
	case len(name) == 1 && name[0] == raisesError, len(name) == 2 && slices.Contains(harmlessPackages, name[0]):
		return effectNone
	case len(name) == 2 && name[0] == statisticsPackage:
		return effectStatistics
	default:
		return effectUnknown
	}
}

// blockCommitsPart is [CommitsPart] for an anonymous PL/SQL block. The block
// can keep a part of its work and then fail when it runs something Ptah cannot
// read, and when something can fail after the block committed rows or ran a
// schema statement. A block that commits its rows at its end, or whose only work
// is one schema statement, keeps nothing when it fails.
//
// It reads the statements of the block, not the functions their expressions
// call.
func blockCommitsPart(statement string, options lexer.Options) bool {
	tokens := significantTokens(statement, options)
	return anonymousBlock(tokens) &&
		(unreadDynamicSQL(statement, options) != "" || readBlock(tokens, options).keepsPart)
}

// blockRead is what the statements of a block have done so far.
type blockRead struct {
	// keepsPart is the answer: the block can fail after it kept something.
	keepsPart bool
	// writes says a statement wrote rows, commits that one committed, and kept
	// that the database keeps something of the block from here on.
	writes, commits, kept bool
	// loops is how many loops stand around the statement.
	loops int
	// handlers has one entry for each open block, which says whether its
	// exception handlers have started.
	handlers []bool
}

// readBlock reads the statements of an anonymous block in the order of its
// text.
func readBlock(tokens []lexer.Token, options lexer.Options) blockRead {
	var read blockRead
	for i, token := range tokens {
		switch {
		case token.MatchIdentifierValue("BEGIN"):
			read.handlers = append(read.handlers, false)
		case token.MatchIdentifierValue("LOOP"):
			if !tokens[max(i-1, 0)].MatchIdentifierValue("END") {
				read.loops++
			}
		case token.Type != lexer.TokenSemicolon && len(read.handlers) > 0 && startsStatementAt(tokens, i):
			read.statement(tokens[i:], options)
		}
	}
	return read
}

// startsStatementAt reports whether a statement of a block can start at i. A
// label ends with two > tokens, and one alone is a comparison.
func startsStatementAt(tokens []lexer.Token, i int) bool {
	if i == 0 || !startsBlockStatement(tokens[i-1]) {
		return false
	}
	return !tokens[i-1].MatchOperatorValue(">") || i > 1 && tokens[i-2].MatchOperatorValue(">")
}

// statement reads the statement tokens start with.
func (r *blockRead) statement(tokens []lexer.Token, options lexer.Options) {
	switch {
	case tokens[0].MatchIdentifierValue("END"):
		r.end(tokens)
		return
	case tokens[0].MatchIdentifierValue("EXCEPTION"):
		r.handlers[len(r.handlers)-1] = true
		return
	}
	r.add(statementEffect(tokens, options), tokens)
}

// add takes in the effect of the statement tokens start with.
func (r *blockRead) add(effect blockEffect, tokens []lexer.Token) {
	if effect == effectNone {
		// A handler runs because an earlier statement failed, which is judged
		// where it stands.
		r.keepsPart = r.keepsPart || r.kept && !slices.Contains(r.handlers, true) && canFail(tokens)
		return
	}
	// Any other statement can fail after what the block kept before it.
	r.keepsPart = r.keepsPart || r.kept
	inLoop := r.loops > 0
	switch effect {
	case effectWrite:
		r.writes = true
		r.keepsPart = r.keepsPart || inLoop && r.commits
	case effectCommit:
		r.commits = true
		r.keepsPart = r.keepsPart || inLoop && r.writes
		r.kept = r.kept || r.writes
	case effectStatistics:
		r.commits = true
		r.keepsPart = r.keepsPart || r.writes
	case effectSchema:
		r.commits = true
		r.keepsPart = r.keepsPart || r.writes || inLoop
		r.kept = true
	default:
		r.keepsPart = true
	}
}

// end closes the loop or the block that tokens, which start with END, end.
func (r *blockRead) end(tokens []lexer.Token) {
	switch {
	case len(tokens) > 1 && tokens[1].MatchIdentifierValue("LOOP"):
		r.loops = max(r.loops-1, 0)
	case len(tokens) > 1 && matchesAny(tokens[1], "IF", "CASE"):
	case len(r.handlers) > 0:
		r.handlers = r.handlers[:len(r.handlers)-1]
	}
}

// canFail reports whether the PL/SQL statement tokens start with can raise an
// error of its own.
func canFail(tokens []lexer.Token) bool {
	if matchesAny(tokens[0], "NULL", "RETURN", "ELSE", "ELSIF", "WHEN", "EXIT", "CONTINUE") {
		return false
	}
	name, called := calledRoutine(tokens)
	return !called || len(name) == 1
}

// statementEffect is what the PL/SQL statement that starts tokens does.
func statementEffect(tokens []lexer.Token, options lexer.Options) blockEffect {
	switch {
	case matchesAny(tokens[0], "INSERT", "UPDATE", "DELETE", "MERGE", "FORALL"):
		return effectWrite
	case tokens[0].MatchIdentifierValue("COMMIT"):
		return effectCommit
	case tokens[0].MatchIdentifierValue("EXECUTE") && len(tokens) > 2 && tokens[1].MatchIdentifierValue("IMMEDIATE"):
		return executedEffect(tokens[2:], options)
	}
	if name, ok := calledRoutine(tokens); ok {
		return routineEffect(name)
	}
	return effectNone
}

// executedEffect is what an EXECUTE IMMEDIATE does, whose argument starts
// tokens.
func executedEffect(tokens []lexer.Token, options lexer.Options) blockEffect {
	executed := executedText(tokens, options)
	if !executed.literal && !executed.leadingWordDecides(options) {
		return effectUnknown
	}
	inner := significantTokens(executed.text, options)
	switch {
	case len(inner) == 0:
		return effectUnknown
	case matchesAny(inner[0], "INSERT", "UPDATE", "DELETE", "MERGE"):
		return effectWrite
	case matchesAny(inner[0], "SELECT", "WITH", "LOCK", "SET"):
		return effectNone
	case inner[0].MatchIdentifierValue("COMMIT"):
		return effectCommit
	case inner[0].MatchIdentifierValue("ALTER") && len(inner) > 1 && inner[1].MatchIdentifierValue("SESSION"):
		return effectNone
	case inner[0].MatchIdentifierValue("CALL"):
		name, _ := calledRoutine(inner[1:])
		return routineEffect(name)
	case anonymousBlock(inner):
		return readBlock(inner, options).effect()
	default:
		return effectSchema
	}
}

// effect is what a block does as one statement of another block.
func (r blockRead) effect() blockEffect {
	switch {
	case r.keepsPart:
		return effectUnknown
	case r.kept:
		return effectSchema
	case r.writes && r.commits:
		return effectUnknown
	case r.commits:
		return effectStatistics
	case r.writes:
		return effectWrite
	default:
		return effectNone
	}
}

// notRoutines are the words that start a PL/SQL statement and look like the
// name of a routine.
var notRoutines = []string{
	"NULL", "RETURN", "RAISE", "EXIT", "CONTINUE", "COMMIT", "ROLLBACK", "END", "SELECT", "WITH",
}

// calledRoutine returns the name of the routine that tokens call, which is
// where a statement is a name, with or without arguments, and nothing else. An
// assignment and a declaration have more after the name.
func calledRoutine(tokens []lexer.Token) (name []string, ok bool) {
	if len(tokens) == 0 || matchesAny(tokens[0], notRoutines...) {
		return nil, false
	}
	at := 0
	for at < len(tokens) && plsqlName(tokens[at]) != "" {
		name = append(name, plsqlName(tokens[at]))
		at++
		if at >= len(tokens) || !tokens[at].MatchOperatorValue(".") {
			break
		}
		at++
	}
	if len(name) == 0 {
		return nil, false
	}
	if at < len(tokens) && tokens[at].MatchOperatorValue("@") {
		// A routine of another database.
		return []string{""}, true
	}
	if at < len(tokens) && tokens[at].MatchOperatorValue("(") {
		for depth := 0; at < len(tokens); at++ {
			if tokens[at].MatchOperatorValue("(") {
				depth++
			}
			if tokens[at].MatchOperatorValue(")") {
				depth--
			}
			if depth == 0 {
				at++
				break
			}
		}
	}
	return name, at >= len(tokens) || tokens[at].Type == lexer.TokenSemicolon
}
