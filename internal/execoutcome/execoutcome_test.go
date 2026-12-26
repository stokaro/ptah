package execoutcome_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/core/ptaherr"
	"ptah.run/internal/execoutcome"
)

// Each row is a failure after which the statement may have been applied: the
// connection broke while the server had it.
func TestUnknown_ConnectionBroke(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "a native operation lost its receipt", err: fmt.Errorf("execution: %w", ptaherr.ErrOutcomeUnknown)},
		{name: "native uncertainty overrides a bad-connection hint", err: errors.Join(driver.ErrBadConn, ptaherr.ErrOutcomeUnknown)},
		{name: "native uncertainty survives cancellation", err: errors.Join(context.Canceled, ptaherr.ErrOutcomeUnknown)},
		{name: "the stream ended", err: fmt.Errorf("failed to receive message: %w", io.ErrUnexpectedEOF)},
		{name: "the server closed the connection", err: fmt.Errorf("read: %w", io.EOF)},
		{name: "a reset", err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}},
		{name: "a broken pipe", err: fmt.Errorf("write: %w", syscall.EPIPE)},
		{name: "a read timeout", err: &net.OpError{Op: "read", Net: "tcp", Err: timeoutError{}}},
		{name: "go-sql-driver/mysql's broken connection", err: fmt.Errorf("query: %w", mysql.ErrInvalidConn)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(execoutcome.Unknown(test.err), qt.IsTrue)
		})
	}
}

// Each row is an error a server sent that says no more than a broken connection
// does. [servercode.OutcomeOpen] has the whole list.
func TestUnknown_ServerLeavesItOpen(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "statement_completion_unknown", err: &pgconn.PgError{Severity: "ERROR", Code: "40003"}},
		{name: "UNKNOWN_STATUS_OF_INSERT", err: &clickhousedriver.Exception{Code: 319}},
		{name: "TIMEOUT_EXCEEDED", err: fmt.Errorf("execute: %w", &clickhousedriver.Exception{Code: 159})},
		{name: "a bad-connection hint beside it", err: errors.Join(driver.ErrBadConn, &pgconn.PgError{Code: "40003"})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(execoutcome.Unknown(test.err), qt.IsTrue)
		})
	}
}

// Each row is a failure whose outcome is known: the server answered, or the
// statement was never sent.
func TestUnknown_OutcomeKnown(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "no failure"},
		{name: "a PostgreSQL refusal", err: &pgconn.PgError{Code: "42P07", Message: `relation "t" already exists`}},
		{
			name: "a PostgreSQL session ended by the server mid-statement",
			err:  &pgconn.PgError{Severity: "FATAL", Code: "57P01", Message: "terminating connection due to administrator command"},
		},
		{name: "a MySQL refusal", err: &mysql.MySQLError{Number: 1050, Message: "Table 't' already exists"}},
		{name: "a statement never sent", err: fmt.Errorf("exec: %w", driver.ErrBadConn)},
		{name: "a failed dial", err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}},
		{name: "an error nothing recognizes", err: errors.New("syntax error at or near \"CREAT\"")},
		{name: "a canceled context, which the caller judges", err: context.Canceled},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(execoutcome.Unknown(test.err), qt.IsFalse)
		})
	}
}

// timeoutError is a network error that says it timed out.
type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }
