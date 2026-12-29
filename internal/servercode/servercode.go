// Package servercode reads the codes a database server answered with out of a
// driver's error.
//
// A run document reports these codes for a caller that must not publish what a
// database said: the message of the same error can quote a row of data or the
// statement, and a code cannot. The migrator's run document, its migration log
// report and the `schema apply` document read through here, so the three agree on
// what each engine's driver gives them.
//
// The reading is from the driver's error type and never from the message, which
// a server can localize.
package servercode

import (
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

// numberedError is what the SQL Server driver's error offers, read through the
// method so that this package does not name a driver it has no other use for.
type numberedError interface {
	error
	SQLErrorNumber() int32
	SQLErrorClass() uint8
}

// Read returns the SQLSTATE and the error number a server answered with.
//
// SQLSTATE comes from the PostgreSQL protocol, which gives no number, and from
// the MySQL protocol, which gives both. SQL Server, Oracle and ClickHouse give a
// number and no SQLSTATE. Both results are empty when the server gave no answer,
// such as after a lost connection or a canceled statement, and for an engine
// whose driver error carries neither, such as SQLite's.
//
// A number means something only on the engine that gave it: 1205 is a deadlock
// on SQL Server and a lock wait timeout on MySQL.
func Read(err error) (sqlState string, errorNumber int) {
	if serverErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return serverErr.Code, 0
	}
	if serverErr, ok := errors.AsType[*mysqldriver.MySQLError](err); ok {
		if serverErr.SQLState != [5]byte{} {
			sqlState = string(serverErr.SQLState[:])
		}
		return sqlState, int(serverErr.Number)
	}
	_, number := DriverNumber(err)
	return "", number
}

// Driver identifies a server whose numeric answers have no SQLSTATE here.
type Driver uint8

const (
	// SQLServer reports a TDS error.
	SQLServer Driver = iota + 1
	// ClickHouse reports a native exception.
	ClickHouse
	// Oracle reports an ORA error.
	Oracle
)

// DriverNumber keeps the driver beside a number because different servers
// assign the same number to unrelated errors. A zero driver means no match.
func DriverNumber(err error) (Driver, int) {
	if serverErr, ok := errors.AsType[numberedError](err); ok {
		return SQLServer, int(serverErr.SQLErrorNumber())
	}
	if serverErr, ok := errors.AsType[*clickhousedriver.Exception](err); ok {
		return ClickHouse, int(serverErr.Code)
	}
	if number := oracleErrorNumber(err); number != 0 {
		return Oracle, number
	}
	return 0, 0
}

// The codes [OutcomeOpen] names, by the engine that gives them.
var (
	openPostgres   = []string{"40003", "08007", "57P02", "XXA00"}
	openMySQL      = []int{1053, 1105, 1180, 1181, 1598, 1927, 2006, 2013, 2055}
	openClickHouse = []int{159, 209, 210, 319, 341, 394, 999}
	openOracle     = []int{28, 1089, 1092, 2050, 2053, 2054, 3113, 3135, 12537, 25405}
)

// OutcomeOpen reports whether a server answered a statement with an error that
// does not say whether the statement took effect. An error a server sends is
// a refusal otherwise, and a caller may run the statement again after it; after
// one of these it may not.
//
//   - The PostgreSQL protocol: SQLSTATE 40003 (statement_completion_unknown),
//     which CockroachDB sends as "result is ambiguous"; 08007
//     (transaction_resolution_unknown); 57P02 (crash_shutdown), which ends a
//     session at any point, the commit included; CockroachDB's XXA00, a
//     transaction that committed with a schema change that did not finish; and
//     class 08 (connection exception) where it ends the session, as PgBouncer
//     reports with 08P01 that its own server connection died. An error of
//     class 08 that keeps the session, such as a wrong parameter count, is a
//     refusal, and so is 57P01 (admin_shutdown): a session ended that way
//     rolls its statement back.
//   - MySQL and MariaDB: 1053 (the server shuts down), 1105 (unknown error),
//     1180 and 1181 (the COMMIT or the ROLLBACK failed), 1598 (the binary log
//     failed, where the storage engine and the log are reconciled after a
//     restart), 1927 (the connection was killed), and 2006, 2013 and 2055, the
//     client library's lost connections, which a proxy forwards.
//   - SQL Server: a severity of 20 or more, which ends the session, such as
//     596 after a KILL. A batch keeps what it committed before.
//   - ClickHouse, which has no transaction to take a statement back: 159
//     (TIMEOUT_EXCEEDED), 209 (SOCKET_TIMEOUT), 210 (NETWORK_ERROR), 319
//     (UNKNOWN_STATUS_OF_INSERT), 341 (UNFINISHED), 394 (QUERY_WAS_CANCELLED)
//     and 999 (KEEPER_EXCEPTION).
//   - Oracle: 28 (the session was killed), 1089 and 1092 (the instance
//     stopped), 2050, 2053 and 2054 (a distributed transaction in doubt), 3113,
//     3135 and 12537 (the connection broke), and 25405 (transaction status
//     unknown).
//
// It is false for an error no server answered, such as a lost connection the
// client noticed, and for an engine whose errors it does not read.
func OutcomeOpen(err error) bool {
	if serverErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return postgresOutcomeOpen(serverErr)
	}
	if serverErr, ok := errors.AsType[*mysqldriver.MySQLError](err); ok {
		return slices.Contains(openMySQL, int(serverErr.Number))
	}
	if serverErr, ok := errors.AsType[numberedError](err); ok {
		return serverErr.SQLErrorClass() >= 20
	}
	if serverErr, ok := errors.AsType[*clickhousedriver.Exception](err); ok {
		return slices.Contains(openClickHouse, int(serverErr.Code))
	}
	return slices.Contains(openOracle, oracleErrorNumber(err))
}

// The text in which each driver writes the code of its error.
var (
	writtenPostgres     = regexp.MustCompile(`\(SQLSTATE ([0-9A-Z]{5})\)`)
	writtenPostgresLost = regexp.MustCompile(`FATAL: [^\n]*\(SQLSTATE 08[0-9A-Z]{3}\)`)
	writtenMySQL        = regexp.MustCompile(`\bError (\d+)(?: \([0-9A-Z]{5}\))?: `)
	writtenClickHouse   = regexp.MustCompile(`\bcode: (\d+), message: `)
	writtenOracle       = regexp.MustCompile(`\bORA-(\d{5})\b`)
)

// WrittenOutcomeOpen is [OutcomeOpen] for the text of an error that is all that
// is left of it, such as the one a revision row keeps. It finds the code where
// the drivers of PostgreSQL, MySQL, ClickHouse and Oracle write it, anywhere in
// text, so a text that quotes such an error is open too. The text of a SQL
// Server error has neither a number nor a severity, and is never open.
func WrittenOutcomeOpen(text string) bool {
	for _, match := range writtenPostgres.FindAllStringSubmatch(text, -1) {
		if slices.Contains(openPostgres, match[1]) {
			return true
		}
	}
	return writtenPostgresLost.MatchString(text) || writesOneOf(text, writtenMySQL, openMySQL) ||
		writesOneOf(text, writtenClickHouse, openClickHouse) || writesOneOf(text, writtenOracle, openOracle)
}

// writesOneOf reports a number of open that written finds in text.
func writesOneOf(text string, written *regexp.Regexp, open []int) bool {
	return slices.ContainsFunc(written.FindAllStringSubmatch(text, -1), func(match []string) bool {
		number, err := strconv.Atoi(match[1])
		return err == nil && slices.Contains(open, number)
	})
}

func postgresOutcomeOpen(serverErr *pgconn.PgError) bool {
	if slices.Contains(openPostgres, serverErr.Code) {
		return true
	}
	// The severity a server localizes has a second field that it does not,
	// which a pooler may leave out.
	fatal := serverErr.SeverityUnlocalized == "FATAL" || serverErr.Severity == "FATAL"
	return fatal && strings.HasPrefix(serverErr.Code, "08")
}

// UniqueViolation reports whether a server refused a statement because a row
// already holds the unique key the statement wrote: SQLSTATE 23505 from the
// PostgreSQL protocol, error 1062 from MySQL and MariaDB, 2627 or 2601 from SQL
// Server, ORA-00001 from Oracle, and the extended result code 1555
// (SQLITE_CONSTRAINT_PRIMARYKEY) or 2067 (SQLITE_CONSTRAINT_UNIQUE) from the
// SQLite driver. It reads the driver's error type, so a number one engine uses
// for this means nothing on another, and it is false for every other error,
// including one no server answered.
func UniqueViolation(err error) bool {
	if serverErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return serverErr.Code == "23505"
	}
	if serverErr, ok := errors.AsType[*mysqldriver.MySQLError](err); ok {
		return serverErr.Number == 1062
	}
	if serverErr, ok := errors.AsType[numberedError](err); ok {
		number := serverErr.SQLErrorNumber()
		return number == 2627 || number == 2601
	}
	if _, ok := errors.AsType[*clickhousedriver.Exception](err); ok {
		return false
	}
	return oracleErrorNumber(err) == 1 || sqliteUniqueViolation(err)
}

// RefusedInATransaction reports whether a PostgreSQL-protocol server refused a
// statement because it ran inside a transaction block: SQLSTATE 25001
// (active_sql_transaction), such as CREATE INDEX CONCURRENTLY or VACUUM in a
// transaction; 2D000 (invalid_transaction_termination), such as a COMMIT in a
// procedure a transaction calls; and 55P04 (unsafe_new_enum_value_usage), an
// enum value used in the transaction that added it. It is false for every
// other error, including one from another protocol and one no server answered.
func RefusedInATransaction(err error) bool {
	serverErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		return false
	}
	switch serverErr.Code {
	case "25001", "2D000", "55P04":
		return true
	}
	return false
}

// ConversionRefused reports whether a server refused to convert a value to
// another type: SQLSTATE class 22 (data exception) from the PostgreSQL and the
// MySQL protocols, such as 22003 numeric_value_out_of_range and 22008
// datetime_field_overflow; 0A000 feature_not_supported from the PostgreSQL
// protocol, which PostgreSQL raises for a NaN or an infinity cast to an integer
// type, so it counts only where the caller has already read the same rows
// without the conversion; SQL Server's arithmetic overflow and conversion
// errors 220, 232, 241, 242, 244, 245, 248, 517, 8114 and 8115; and ClickHouse's
// codes 69 (ARGUMENT_OUT_OF_BOUND), 70 (CANNOT_CONVERT_TYPE), 321
// (VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE) and 407 (DECIMAL_OVERFLOW). It is false for
// every other error, such as a canceled statement, a lock timeout or a lost
// connection, and for an engine whose errors it does not read.
func ConversionRefused(err error) bool {
	if serverErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return strings.HasPrefix(serverErr.Code, "22") || serverErr.Code == "0A000"
	}
	if serverErr, ok := errors.AsType[*mysqldriver.MySQLError](err); ok {
		return serverErr.SQLState[0] == '2' && serverErr.SQLState[1] == '2'
	}
	if serverErr, ok := errors.AsType[numberedError](err); ok {
		switch serverErr.SQLErrorNumber() {
		case 220, 232, 241, 242, 244, 245, 248, 517, 8114, 8115:
			return true
		}
		return false
	}
	if serverErr, ok := errors.AsType[*clickhousedriver.Exception](err); ok {
		switch serverErr.Code {
		case 69, 70, 321, 407:
			return true
		}
	}
	return false
}
