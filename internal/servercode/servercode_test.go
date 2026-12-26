package servercode_test

import (
	"errors"
	"fmt"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	mssql "github.com/microsoft/go-mssqldb"

	"ptah.run/internal/servercode"
)

// The messages hold what the document must not repeat, so a row that read a
// code out of one would fail on its expected value.
func TestRead_HappyPath(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantState  string
		wantNumber int
	}{
		{
			name:      "the PostgreSQL protocol gives a SQLSTATE and no number",
			err:       &pgconn.PgError{Code: "23505", Message: "duplicate key value"},
			wantState: "23505",
		},
		{
			name:       "the MySQL protocol gives both",
			err:        &mysqldriver.MySQLError{Number: 1062, SQLState: [5]byte{'2', '3', '0', '0', '0'}, Message: "Duplicate entry 'x'"},
			wantState:  "23000",
			wantNumber: 1062,
		},
		{
			name:       "the MySQL protocol may leave the SQLSTATE out",
			err:        &mysqldriver.MySQLError{Number: 1105, Message: "unknown"},
			wantNumber: 1105,
		},
		{
			name:       "SQL Server gives a number and no SQLSTATE",
			err:        mssql.Error{Number: 2627, Message: "The duplicate key value is (x)."},
			wantNumber: 2627,
		},
		{
			name:       "ClickHouse gives a number and no SQLSTATE",
			err:        &clickhousedriver.Exception{Code: 60, Message: "Unknown table"},
			wantNumber: 60,
		},
		{
			name:       "an answer is found through the wrapping a writer adds",
			err:        fmt.Errorf("failed to execute: %w", fmt.Errorf("SQL execution failed: %w\nSQL: INSERT", mssql.Error{Number: 208})),
			wantNumber: 208,
		},
		{
			name:      "an answer is found through a join",
			err:       errors.Join(errors.New("rollback failed"), fmt.Errorf("commit: %w", &pgconn.PgError{Code: "23503"})),
			wantState: "23503",
		},
		{name: "an error no server wrote", err: errors.New("connection lost; 23505")},
		{name: "no error"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			state, number := servercode.Read(test.err)
			c.Assert(state, qt.Equals, test.wantState)
			c.Assert(number, qt.Equals, test.wantNumber)
		})
	}
}

// Each row is an error after which the statement may have taken effect, by the
// meaning its engine gives the code.
func TestOutcomeOpen_HappyPath(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "CockroachDB's result is ambiguous", err: &pgconn.PgError{Severity: "ERROR", Code: "40003"}},
		{name: "a transaction resolution the server does not know", err: &pgconn.PgError{Code: "08007"}},
		{name: "a server that crashed", err: &pgconn.PgError{Code: "57P02"}},
		{name: "CockroachDB's commit without its schema change", err: &pgconn.PgError{Code: "XXA00"}},
		{name: "a pooler lost its server connection", err: &pgconn.PgError{Severity: "FATAL", Code: "08P01"}},
		{
			name: "a connection failure under a localized severity",
			err:  &pgconn.PgError{Severity: "FATALE", SeverityUnlocalized: "FATAL", Code: "08006"},
		},
		{name: "MySQL shuts down", err: &mysqldriver.MySQLError{Number: 1053}},
		{name: "MySQL's unknown error", err: &mysqldriver.MySQLError{Number: 1105}},
		{name: "MySQL failed at the commit", err: &mysqldriver.MySQLError{Number: 1180}},
		{name: "MySQL failed at the rollback", err: &mysqldriver.MySQLError{Number: 1181}},
		{name: "MySQL failed at the binary log", err: &mysqldriver.MySQLError{Number: 1598}},
		{name: "MariaDB's killed connection", err: &mysqldriver.MySQLError{Number: 1927}},
		{name: "a proxy that found the server gone", err: &mysqldriver.MySQLError{Number: 2006}},
		{name: "a proxy that lost the server", err: &mysqldriver.MySQLError{Number: 2013}},
		{name: "a proxy that lost the server while reading", err: &mysqldriver.MySQLError{Number: 2055}},
		{name: "SQL Server's killed session", err: mssql.Error{Number: 596, Class: 21}},
		{name: "SQL Server's lowest fatal severity", err: mssql.Error{Number: 21, Class: 20}},
		{name: "ClickHouse's timeout", err: &clickhousedriver.Exception{Code: 159}},
		{name: "ClickHouse's socket timeout", err: &clickhousedriver.Exception{Code: 209}},
		{name: "ClickHouse's network error", err: &clickhousedriver.Exception{Code: 210}},
		{name: "ClickHouse's insert of unknown status", err: &clickhousedriver.Exception{Code: 319}},
		{name: "ClickHouse's unfinished mutation", err: &clickhousedriver.Exception{Code: 341}},
		{name: "ClickHouse's canceled query", err: &clickhousedriver.Exception{Code: 394}},
		{name: "ClickHouse's keeper error", err: &clickhousedriver.Exception{Code: 999}},
		{
			name: "an answer found through the wrapping a writer adds",
			err:  fmt.Errorf("SQL execution failed: %w\nSQL: INSERT", &clickhousedriver.Exception{Code: 159}),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(servercode.OutcomeOpen(test.err), qt.IsTrue)
		})
	}
}

// Each row is a refusal, or an error no server answered. A number means what
// the engine that sent it says: MySQL's 159 is not ClickHouse's timeout, and
// ClickHouse's 28 is not Oracle's killed session.
func TestOutcomeOpen_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "no error"},
		{name: "an error no server wrote", err: errors.New("40003: connection lost")},
		{name: "PostgreSQL's duplicate table", err: &pgconn.PgError{Severity: "ERROR", Code: "42P07"}},
		{name: "PostgreSQL's serialization failure", err: &pgconn.PgError{Severity: "ERROR", Code: "40001"}},
		{name: "a session an administrator ended", err: &pgconn.PgError{Severity: "FATAL", Code: "57P01"}},
		{name: "a protocol violation that keeps the session", err: &pgconn.PgError{Severity: "ERROR", Code: "08P01"}},
		{name: "a MySQL refusal", err: &mysqldriver.MySQLError{Number: 1064}},
		{name: "MySQL's error 159", err: &mysqldriver.MySQLError{Number: 159}},
		{name: "a SQL Server refusal", err: mssql.Error{Number: 2714, Class: 16}},
		{name: "SQL Server out of resources", err: mssql.Error{Number: 1105, Class: 17}},
		{name: "a ClickHouse refusal", err: &clickhousedriver.Exception{Code: 57}},
		{name: "ClickHouse's error 28", err: &clickhousedriver.Exception{Code: 28}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(servercode.OutcomeOpen(test.err), qt.IsFalse)
		})
	}
}

// A revision row keeps the text of an error alone, as the engine's driver
// writes it and a writer wraps it.
func TestWrittenOutcomeOpen(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "CockroachDB's result is ambiguous", err: &pgconn.PgError{Severity: "ERROR", Code: "40003"}, want: true},
		{name: "a server that crashed", err: &pgconn.PgError{Severity: "FATAL", Code: "57P02"}, want: true},
		{name: "a pooler lost its server connection", err: &pgconn.PgError{Severity: "FATAL", Message: "server conn crashed?", Code: "08P01"}, want: true},
		{name: "a protocol violation that keeps the session", err: &pgconn.PgError{Severity: "ERROR", Code: "08P01"}},
		{name: "a PostgreSQL refusal", err: &pgconn.PgError{Severity: "ERROR", Code: "42P07"}},
		{name: "MySQL shuts down", err: &mysqldriver.MySQLError{Number: 1053, SQLState: [5]byte{'0', '8', 'S', '0', '1'}}, want: true},
		{name: "MySQL's unknown error without a SQLSTATE", err: &mysqldriver.MySQLError{Number: 1105}, want: true},
		{name: "a MySQL refusal", err: &mysqldriver.MySQLError{Number: 1064}},
		{name: "ClickHouse's canceled query", err: &clickhousedriver.Exception{Code: 394, Message: "Query was cancelled"}, want: true},
		{name: "a ClickHouse refusal", err: &clickhousedriver.Exception{Code: 57}},
		{name: "MySQL's error 394", err: &mysqldriver.MySQLError{Number: 394}},
		{name: "SQL Server's killed session, whose text has no number", err: mssql.Error{Number: 596, Class: 21, Message: "Cannot continue"}},
		{name: "Oracle's killed session", err: errors.New("ORA-00028: your session has been killed"), want: true},
		{name: "an Oracle refusal", err: errors.New("ORA-00955: name is already used by an existing object")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			text := fmt.Errorf("SQL execution failed: %w\nSQL: INSERT", test.err).Error()
			c.Assert(servercode.WrittenOutcomeOpen(text), qt.Equals, test.want)
		})
	}
}

// Only the refusal of a duplicate key is a unique violation. A deadlock, a
// refused privilege and a lost connection keep their own meaning, and a
// number means what the engine that sent it says: ClickHouse's code 1 is not
// Oracle's ORA-00001.
func TestUniqueViolation(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "PostgreSQL unique_violation", err: &pgconn.PgError{Code: "23505"}, want: true},
		{name: "PostgreSQL serialization failure", err: &pgconn.PgError{Code: "40001"}},
		{name: "PostgreSQL insufficient privilege", err: &pgconn.PgError{Code: "42501"}},
		{name: "PostgreSQL foreign_key_violation", err: &pgconn.PgError{Code: "23503"}},
		{name: "PostgreSQL not_null_violation", err: &pgconn.PgError{Code: "23502"}},
		{name: "MySQL duplicate entry", err: &mysqldriver.MySQLError{Number: 1062}, want: true},
		{name: "MySQL deadlock", err: &mysqldriver.MySQLError{Number: 1213}},
		{name: "MySQL command denied", err: &mysqldriver.MySQLError{Number: 1142}},
		{name: "MySQL foreign key violation", err: &mysqldriver.MySQLError{Number: 1452}},
		{name: "SQL Server primary key violation", err: mssql.Error{Number: 2627}, want: true},
		{name: "SQL Server unique index violation", err: mssql.Error{Number: 2601}, want: true},
		{name: "SQL Server deadlock victim", err: mssql.Error{Number: 1205}},
		{name: "ClickHouse code 1", err: &clickhousedriver.Exception{Code: 1}},
		{name: "a wrapped duplicate key", err: fmt.Errorf("record: %w", &pgconn.PgError{Code: "23505"}), want: true},
		{name: "an error no server wrote", err: errors.New("duplicate key value violates unique constraint")},
		{name: "no error"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(servercode.UniqueViolation(test.err), qt.Equals, test.want)
		})
	}
}

// TestRefusedInATransaction reads the three SQLSTATEs a PostgreSQL-protocol
// server refuses a statement with for running inside a transaction block, and
// nothing else: a MySQL-protocol error carrying 25001 is from an engine whose
// rollback does not undo a schema change.
func TestRefusedInATransaction(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "PostgreSQL active_sql_transaction", err: &pgconn.PgError{Code: "25001"}, want: true},
		{name: "PostgreSQL invalid_transaction_termination", err: &pgconn.PgError{Code: "2D000"}, want: true},
		{name: "PostgreSQL unsafe_new_enum_value_usage", err: &pgconn.PgError{Code: "55P04"}, want: true},
		{name: "a wrapped refusal", err: fmt.Errorf("failed to apply migration: %w", &pgconn.PgError{Code: "25001"}), want: true},
		{name: "PostgreSQL in_failed_sql_transaction", err: &pgconn.PgError{Code: "25P02"}},
		{name: "PostgreSQL no_active_sql_transaction", err: &pgconn.PgError{Code: "25P01"}},
		{name: "PostgreSQL syntax error", err: &pgconn.PgError{Code: "42601"}},
		{name: "MySQL with the SQLSTATE 25001", err: &mysqldriver.MySQLError{Number: 1568, SQLState: [5]byte{'2', '5', '0', '0', '1'}}},
		{name: "an error no server wrote", err: errors.New("CREATE INDEX CONCURRENTLY cannot run inside a transaction block")},
		{name: "no error"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(servercode.RefusedInATransaction(test.err), qt.Equals, test.want)
		})
	}
}

// TestConversionRefused reads a server's refusal to convert a value, which a
// rounding scan names as the type's to answer for, apart from an error that
// says nothing about the value: a canceled statement, a lock timeout and a lost
// connection are reported as what they are.
func TestConversionRefused(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "PostgreSQL numeric_value_out_of_range", err: &pgconn.PgError{Code: "22003"}, want: true},
		{name: "PostgreSQL datetime_field_overflow", err: &pgconn.PgError{Code: "22008"}, want: true},
		{name: "PostgreSQL NaN or infinity to an integer", err: &pgconn.PgError{Code: "0A000"}, want: true},
		{name: "a wrapped refusal", err: fmt.Errorf("read: %w", &pgconn.PgError{Code: "22003"}), want: true},
		{name: "PostgreSQL query_canceled", err: &pgconn.PgError{Code: "57014"}},
		{name: "PostgreSQL lock_not_available", err: &pgconn.PgError{Code: "55P03"}},
		{name: "PostgreSQL insufficient privilege", err: &pgconn.PgError{Code: "42501"}},
		{name: "MySQL out of range", err: &mysqldriver.MySQLError{Number: 1264, SQLState: [5]byte{'2', '2', '0', '0', '3'}}, want: true},
		{name: "MySQL query interrupted", err: &mysqldriver.MySQLError{Number: 1317, SQLState: [5]byte{'7', '0', '1', '0', '0'}}},
		{name: "MySQL with no SQLSTATE", err: &mysqldriver.MySQLError{Number: 1264}},
		{name: "SQL Server arithmetic overflow converting", err: mssql.Error{Number: 8115}, want: true},
		{name: "SQL Server datetime out of range", err: mssql.Error{Number: 242}, want: true},
		{name: "SQL Server datetime overflow", err: mssql.Error{Number: 517}, want: true},
		{name: "SQL Server lock request timeout", err: mssql.Error{Number: 1222}},
		{name: "SQL Server deadlock victim", err: mssql.Error{Number: 1205}},
		{name: "ClickHouse decimal overflow", err: &clickhousedriver.Exception{Code: 407}, want: true},
		{name: "ClickHouse cannot convert type", err: &clickhousedriver.Exception{Code: 70}, want: true},
		{name: "ClickHouse timeout exceeded", err: &clickhousedriver.Exception{Code: 159}},
		{name: "an error no server wrote", err: errors.New("numeric field overflow")},
		{name: "no error"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(servercode.ConversionRefused(test.err), qt.Equals, test.want)
		})
	}
}
