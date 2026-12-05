package descriptor

import (
	"fmt"
	"strings"
)

// ScanLock states how a run keeps writers out of a table from the last read of
// its rows ([Rounding]) until the statement that converts a column of it has
// run. Without the lock a row written between the read and the statement holds
// a value the read did not see, and the server converts it without an error.
//
// A lock without a Release lasts until the transaction that took it ends: it
// is taken at the start of the transaction that runs the converting statement,
// before any other statement, so the read that follows sees every row a writer
// committed. A lock with a Release belongs to the session: it is taken right
// before the converting statement and released right after it, because a
// session that holds it can reach no other table.
//
// The zero value takes no lock, and a run that reads the rows of a [Rounding]
// change then warns that a row written after the read is converted unread,
// with the reason Absent gives.
type ScanLock struct {
	// Table is the statement that locks one table against writers, with
	// {table} standing for the table's name, quoted and qualified as the
	// engine writes it, such as `LOCK TABLE {table} IN SHARE ROW EXCLUSIVE
	// MODE`. Where Tables is set, Table is one table's entry in the statement
	// Tables states, such as `{table} WRITE`.
	Table string `json:"table,omitempty"`
	// Tables is the one statement that locks every table of a run at once,
	// with {tables} standing for each table's Table entry, joined by ", ",
	// such as `LOCK TABLES {tables}`. It is set where a lock statement
	// releases every lock the session held before it, as LOCK TABLES does on
	// MySQL and MariaDB: a statement for each table would leave every table
	// but the last open to writers. Empty means a Table statement for each
	// table.
	Tables string `json:"tables,omitempty"`
	// Release is the statement that releases every lock Table took, such as
	// `UNLOCK TABLES`, where the end of a transaction does not. Empty means
	// the lock lasts until the transaction ends.
	Release string `json:"release,omitempty"`
	// Absent says why the engine takes no lock, in a clause that completes
	// "the read holds no lock because ...". It is set only where Table is
	// empty.
	Absent string `json:"absent,omitempty"`
}

// ScanLockTable is the placeholder [ScanLock.Table] holds for the table's name.
const ScanLockTable = "{table}"

// ScanLockTables is the placeholder [ScanLock.Tables] holds for the entries of
// every table it locks.
const ScanLockTables = "{tables}"

// validateScanLock refuses a lock statement without its placeholder, a
// statement for every table without the entry of one, a release without a
// lock, and a reason beside a lock.
func (d Dialect) validateScanLock() error {
	lock := d.ScanLock
	switch {
	case lock.Table != "" && !strings.Contains(lock.Table, ScanLockTable):
		return fmt.Errorf("%w: dialect %q: the scan lock %q has no %s", ErrInvalidDescriptor, d.Name, lock.Table, ScanLockTable)
	case lock.Tables != "" && lock.Table == "":
		return fmt.Errorf("%w: dialect %q: the scan lock states a statement for every table %q and no entry for one",
			ErrInvalidDescriptor, d.Name, lock.Tables)
	case lock.Tables != "" && !strings.Contains(lock.Tables, ScanLockTables):
		return fmt.Errorf("%w: dialect %q: the scan lock %q has no %s", ErrInvalidDescriptor, d.Name, lock.Tables, ScanLockTables)
	case lock.Release != "" && lock.Table == "":
		return fmt.Errorf("%w: dialect %q: the scan lock states a release %q and no lock", ErrInvalidDescriptor, d.Name, lock.Release)
	case lock.Absent != "" && lock.Table != "":
		return fmt.Errorf("%w: dialect %q: the scan lock states a lock and a reason it has none", ErrInvalidDescriptor, d.Name)
	}
	return nil
}
