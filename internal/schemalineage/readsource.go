package schemalineage

import (
	"ptah.run/internal/lexer"
)

// readSourceRef is the one table a statement reads, the word naming what kind
// of read it is, and the token positions that are written rather than read.
type readSourceRef struct {
	table     string
	statement string
	// written holds the indexes of assignment targets. In `UPDATE t SET c = 1`
	// the column c is written and not read, and the two roles are told apart by
	// position rather than by name -- `SET c = c + 1` has both.
	written map[int]bool
}

// readSource resolves what a statement reads, or reports that it could not.
//
// It reports false for anything with more than one table in scope. That is the
// same line the view half draws, and for the same reason: an unqualified column
// cannot be attributed when two tables could own it.
func readSource(tokens []lexer.Token, reading bodyReading) (readSourceRef, bool) {
	switch lowerRoutineWord(tokens) {
	case "SELECT", "PERFORM":
		return selectReadSource(tokens, reading)
	case "UPDATE":
		return updateReadSource(tokens)
	case "DELETE":
		return deleteReadSource(tokens)
	default:
		return readSourceRef{}, false
	}
}

// selectReadSource resolves a SELECT or PERFORM over one source.
func selectReadSource(tokens []lexer.Token, reading bodyReading) (readSourceRef, bool) {
	_, fromStart, err := selectAndFrom(tokens, reading)
	if err != nil {
		return readSourceRef{}, false
	}
	ref, err := singleSource(tokens, fromStart, reading)
	if err != nil {
		return readSourceRef{}, false
	}
	return readSourceRef{table: ref.table, statement: "select"}, true
}

// updateReadSource resolves `UPDATE t SET ...` and marks the assigned columns.
//
// A statement with a FROM clause is refused: `UPDATE t SET c = u.v FROM u`
// brings a second table into scope, and an unqualified column stops being
// attributable to either.
func updateReadSource(tokens []lexer.Token) (readSourceRef, bool) {
	table, offset, ok := updateParts(tokens)
	if !ok {
		return readSourceRef{}, false
	}
	targets := assignedColumnPositions(tokens[offset:])
	if len(targets) == 0 {
		return readSourceRef{}, false
	}
	written := make(map[int]bool, len(targets))
	for _, position := range targets {
		written[offset+position] = true
		for position >= 2 && tokens[offset+position-1].MatchOperatorValue(".") {
			position -= 2
			written[offset+position] = true
		}
	}
	return readSourceRef{table: table, statement: "update", written: written}, true
}

// deleteReadSource resolves `DELETE FROM t`.
//
// A USING clause is refused for the reason an UPDATE's FROM is: it puts a
// second table in scope.
func deleteReadSource(tokens []lexer.Token) (readSourceRef, bool) {
	target, ok := deleteTarget(tokens)
	return readSourceRef{table: target.table, statement: "delete"}, ok
}
