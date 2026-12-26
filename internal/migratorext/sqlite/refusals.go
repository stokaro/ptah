package sqlite

import (
	"context"

	"ptah.run/internal/migratorext"
	"ptah.run/internal/servercode"
)

// refusals reads the answers of SQLite to a statement with OR FAIL, which keeps
// the rows it wrote before the one that broke a constraint.
type refusals struct{}

// genericError is SQLITE_ERROR, the code of a statement SQLite cannot prepare:
// a syntax error or a name that does not exist. A failure while the statement
// runs that has this code takes the statement back, because OR FAIL is about
// constraints alone.
const genericError = 1

// RanNothing reports a statement that failed for anything but a constraint.
func (refusals) RanNothing(_ context.Context, _ migratorext.Queryer, failed migratorext.FailedStatement) bool {
	return servercode.SQLiteResult(failed.Err)&0xff == genericError
}
