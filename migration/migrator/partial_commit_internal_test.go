package migrator

// White-box testing required: what a failure left is read from errors that the
// executor builds and from the answers of engines that need a server, so the
// rows of a real run reach only the few shapes SQLite has. The live tests of
// integration/migrator run the same shapes on the engines.

import (
	"context"
	"errors"
	"io"
	"testing"

	clickhousedriver "github.com/ClickHouse/clickhouse-go/v2"
	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/core/dataext"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/builtin"
)

// answeringSession answers every query with one row.
type answeringSession struct {
	migratorext.Queryer
	row []any
}

func (s answeringSession) QueryRowContext(context.Context, string, ...any) dataext.Row { return s }
func (s answeringSession) Err() error                                                  { return nil }

func (s answeringSession) Scan(targets ...any) error {
	for i, target := range targets {
		switch target := target.(type) {
		case *string:
			*target = s.row[i].(string)
		case *int64:
			*target = s.row[i].(int64)
		case interface{ Scan(any) error }:
			if err := target.Scan(s.row[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestAnsweredFailure(t *testing.T) {
	table := []any{"MergeTree", int64(0), int64(1048449)}
	tests := []struct {
		name           string
		dialect        string
		statement      string
		row            []any
		err            error
		outcomeUnknown bool
		keptNothing    bool
	}{
		{
			name: "rows written block by block", dialect: "clickhouse", statement: "INSERT INTO led SELECT number FROM numbers(5)",
			row: table, err: &clickhousedriver.Exception{Code: 469}, outcomeUnknown: true,
		},
		{
			name: "a missing column of the query", dialect: "clickhouse", statement: "INSERT INTO led SELECT b FROM numbers(5)",
			row: table, err: &clickhousedriver.Exception{Code: 47}, keptNothing: true,
		},
		{
			name: "a refused INSERT whose error leaves the outcome open", dialect: "clickhouse", statement: "INSERT INTO led SELECT 1",
			row: table, err: &clickhousedriver.Exception{Code: 319}, outcomeUnknown: true,
		},
		{
			name: "a table, which needs no note", dialect: "clickhouse", statement: "CREATE TABLE led (v Int32) ENGINE = Memory",
			row: table, err: &clickhousedriver.Exception{Code: 57},
		},
		{
			name: "a CALL of a missing procedure", dialect: "mysql", statement: "CALL lr(1)", row: []any{"app", int64(1)},
			err: &mysqldriver.MySQLError{Number: 1305, Message: "PROCEDURE app.lr does not exist"}, keptNothing: true,
		},
		{
			name: "a CALL that calls a missing procedure", dialect: "mysql", statement: "CALL lr(1)", row: []any{"app", int64(1)},
			err: &mysqldriver.MySQLError{Number: 1305, Message: "PROCEDURE app.missing does not exist"},
		},
		{
			name: "a missing table, which needs no note", dialect: "mysql", statement: "INSERT INTO led VALUES (1)",
			err: &mysqldriver.MySQLError{Number: 1146, Message: "Table 'app.led' doesn't exist"},
		},
		{
			name: "a CALL that lost its connection", dialect: "postgres", statement: "CALL lr(1)",
			err: io.ErrUnexpectedEOF, outcomeUnknown: true,
		},
		{
			name: "a CALL of a missing PostgreSQL procedure", dialect: "postgres", statement: "CALL lr(1)",
			err: &pgconn.PgError{Code: "42883", Position: 6}, keptNothing: true,
		},
		{name: "a comment", dialect: "mysql", statement: "-- nothing", err: errors.New("empty")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			got := answeredFailure(
				c.Context(), answeringSession{row: test.row}, builtin.Lookup(test.dialect), test.dialect, test.statement, test.err)

			c.Assert(got.outcomeUnknown, qt.Equals, test.outcomeUnknown)
			c.Assert(got.keptNothing, qt.Equals, test.keptNothing)
			c.Assert(got, qt.ErrorIs, test.err)
		})
	}
}

func TestRemainsAfter(t *testing.T) {
	answered := func(statement string, keptNothing bool) error {
		return sentStatementError(&markedStatementError{err: errors.New("refused"), keptNothing: keptNothing}, statement, 1, 2)
	}
	crashed := sentStatementError(&pgconn.PgError{Code: "57P02"}, "INSERT INTO led VALUES (1)", 1, 2)
	tests := []struct {
		name    string
		dialect string
		mode    MigrationTxMode
		failure error
		want    statementRemains
	}{
		{
			name: "a CALL that ran", dialect: "postgres", mode: MigrationTxModeNone,
			failure: answered("CALL lr()", false), want: remainsPart,
		},
		{
			name: "a CALL the server refused", dialect: "postgres", mode: MigrationTxModeNone,
			failure: answered("CALL lr()", true), want: remainsNothing,
		},
		{
			name: "a CALL that was not sent", dialect: "postgres", mode: MigrationTxModeNone,
			failure: &MigrationExecutionError{Err: errors.New("refused"), Statement: "CALL lr()"}, want: remainsNothing,
		},
		{
			name: "a CALL that a transaction of the file took back", dialect: "postgres", mode: MigrationTxModeNone,
			failure: &committedProgressFailure{err: answered("CALL lr()", false), tookBack: true}, want: remainsNothing,
		},
		{
			name: "a CALL outside the transactions of the file", dialect: "postgres", mode: MigrationTxModeNone,
			failure: &committedProgressFailure{err: answered("CALL lr()", false)}, want: remainsPart,
		},
		{
			name: "a CALL in the migration's transaction", dialect: "postgres", mode: MigrationTxModeFile,
			failure: answered("CALL lr()", false), want: remainsNothing,
		},
		{
			name: "a T-SQL call in a transaction that was rolled back", dialect: "sqlserver", mode: MigrationTxModeFile,
			failure: &migrationTransactionRolledBackError{version: 1, cause: answered("EXEC lr", false)}, want: remainsNothing,
		},
		{
			name: "a T-SQL call in a transaction whose rollback failed", dialect: "sqlserver", mode: MigrationTxModeFile,
			failure: answered("EXEC lr", false), want: remainsPart,
		},
		{
			name: "a statement that runs whole", dialect: "postgres", mode: MigrationTxModeNone,
			failure: answered("INSERT INTO led VALUES (1)", false), want: remainsUnsaid,
		},
		{
			name: "a ClickHouse INSERT that wrote nothing", dialect: "clickhouse", mode: MigrationTxModeNone,
			failure: answered("INSERT INTO led VALUES (1)", true), want: remainsNothing,
		},
		{
			name: "an error that leaves the outcome open, taken back with the transaction", dialect: "postgres",
			mode: MigrationTxModeFile, failure: crashed, want: remainsNothing,
		},
		{
			name: "a failure of no statement", dialect: "postgres", mode: MigrationTxModeNone,
			failure: errors.New("lock"), want: remainsUnsaid,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(remainsAfter(test.failure, test.dialect, test.mode), qt.Equals, test.want)
		})
	}
}
