//go:build !js

package servercode

import (
	"errors"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// sqliteUniqueViolation reports whether err is the SQLite driver's refusal of
// a key a row already holds: the extended result codes
// SQLITE_CONSTRAINT_PRIMARYKEY and SQLITE_CONSTRAINT_UNIQUE. Every other
// constraint SQLite reports, such as NOT NULL or CHECK, has a code of its own.
func sqliteUniqueViolation(err error) bool {
	code := SQLiteResult(err)
	return code == sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY || code == sqlite3.SQLITE_CONSTRAINT_UNIQUE
}

// SQLiteResult returns the extended result code of an error from the SQLite
// driver, whose low byte is the primary code, or 0 for any other error.
func SQLiteResult(err error) int {
	if serverErr, ok := errors.AsType[*sqlite.Error](err); ok {
		return serverErr.Code()
	}
	return 0
}
