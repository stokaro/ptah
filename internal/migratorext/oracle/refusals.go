package oracle

import (
	"context"
	"slices"
	"strings"

	"ptah.run/internal/migratorext"
	"ptah.run/internal/servercode"
)

// refusals reads the answers of Oracle to a CALL or an anonymous block.
//
// Measured on Oracle 23.26: every error raised while PL/SQL runs carries the
// line it stopped at, ORA-06512, also for the text an EXECUTE IMMEDIATE runs.
// An error of the CALL or of the block's compilation does not.
type refusals struct{}

// refusedCodes are the errors of a statement the server did not start: 907 (a
// parenthesis is missing), 1722 (an argument is not a number), 3001 (a
// subquery in a CALL), 6550 (the block does not compile), 6553 (the arguments
// do not fit the procedure), 6575 (the procedure is invalid) and 6576 (no such
// procedure).
var refusedCodes = []int{907, 1722, 3001, 6550, 6553, 6575, 6576}

// runningLine is in the error of PL/SQL that ran.
const runningLine = "ORA-06512"

// RanNothing reports one of those errors with no line of running PL/SQL.
func (refusals) RanNothing(_ context.Context, _ migratorext.Queryer, failed migratorext.FailedStatement) bool {
	_, number := servercode.Read(failed.Err)
	return slices.Contains(refusedCodes, number) && !strings.Contains(failed.Err.Error(), runningLine)
}
