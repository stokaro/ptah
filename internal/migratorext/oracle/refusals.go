package oracle

import (
	"context"
	"slices"
	"strings"

	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/servercode"
)

// refusals reads the answers of Oracle to a CALL or an anonymous block.
//
// Measured on Oracle 23.26: every error raised while PL/SQL runs carries the
// line it stopped at, ORA-06512, also for the text an EXECUTE IMMEDIATE runs.
// An error of the CALL or of the block's compilation does not. That line comes
// last, and the server cuts the text at 2048 bytes: ten errors of a block that
// EXECUTE IMMEDIATE ran, with names of 88 letters in them, left no room for it.
type refusals struct{}

// refusedCodes are the errors of a statement the server did not start: 907 (a
// parenthesis is missing), 3001 (a subquery in a CALL), 6550 (the block does not
// compile), 6553 (the arguments do not fit the procedure), 6575 (the procedure
// is invalid) and 6576 (no such procedure).
var refusedCodes = []int{907, 3001, 6550, 6553, 6575, 6576}

const (
	// invalidNumber is ORA-01722: an argument of the CALL is not a number. The
	// server computes the arguments first, and a function in one can commit rows
	// in a transaction of its own.
	invalidNumber = 1722
	// runningLine is in the error of PL/SQL that ran.
	runningLine = "ORA-06512"
	// wholeText is the length in bytes up to which an error text is not cut.
	wholeText = 2000
)

// RanNothing reports one of those errors, in a text that is not cut, with no
// line of running PL/SQL. An argument that is not a number proves it only for a
// CALL that computes none.
func (refusals) RanNothing(_ context.Context, _ migratorext.Queryer, failed migratorext.FailedStatement) bool {
	text := failed.Err.Error()
	if len(text) >= wholeText || strings.Contains(text, runningLine) {
		return false
	}
	_, number := servercode.Read(failed.Err)
	if number == invalidNumber {
		call, ok := migratorext.ReadCall(failed.Tokens)
		return ok && call.Complete && literalArguments(failed.Tokens)
	}
	return slices.Contains(refusedCodes, number)
}

// literalArguments reports a CALL with no name in its arguments. A name can be a
// function, also without parentheses after it. The lexer gives a number the
// token of a name.
func literalArguments(call []lexer.Token) bool {
	open := slices.IndexFunc(call, func(token lexer.Token) bool { return token.MatchOperatorValue("(") })
	return open > 0 && !slices.ContainsFunc(call[open:], func(token lexer.Token) bool {
		return token.Type == lexer.TokenIdentifier && !strings.ContainsAny(token.Value[:1], "0123456789") ||
			strings.HasPrefix(token.Value, `"`)
	})
}
