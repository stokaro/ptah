package builtin_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/sijms/go-ora/v3/network"

	"ptah.run/core/dataext"
	"ptah.run/internal/dbschema/dbtest"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/migratorext/builtin"
)

func significant(dialect, statement string) []lexer.Token {
	lexr := lexer.NewLexerWithOptions(statement, dialectlexer.Options(dialect))
	var tokens []lexer.Token
	for token := lexr.NextToken(); token.Type != lexer.TokenEOF; token = lexr.NextToken() {
		if token.Type != lexer.TokenWhitespace && token.Type != lexer.TokenComment {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

// session is a connection as the migrator hands it to an engine.
type session struct{ *sql.DB }

func (s session) QueryRowContext(ctx context.Context, query string, args ...any) dataext.Row {
	return s.DB.QueryRowContext(ctx, query, args...)
}

// ranNothing asks the engine of dialect about a statement that failed with err
// on a session that answers every query with rows.
func ranNothing(c *qt.C, dialect, statement string, rows [][]driver.Value, err error) bool {
	c.Helper()
	db := dbtest.OpenOneConnection(c, func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
		columns := []string{"answer", "count"}
		for _, row := range rows {
			columns = columns[:len(row)]
		}
		return dbtest.QueryResult{Columns: columns, Rows: rows}, nil
	})
	return builtin.Lookup(dialect).Refusals.RanNothing(c.Context(), session{db.SQL},
		migratorext.FailedStatement{Text: statement, Tokens: significant(dialect, statement), Err: err})
}

func postgresError(code, message string, position int32) *pgconn.PgError {
	return &pgconn.PgError{Code: code, Message: message, Position: position}
}

// tsqlError is what the driver returns for answers: the last one, with all of
// them in it.
func tsqlError(answers ...mssql.Error) error {
	last := answers[len(answers)-1]
	last.All = answers
	return last
}

// A server that refuses a call for its text, for a name in it or for a missing
// privilege runs nothing of it.
func TestRefusals_RefusedStatement(t *testing.T) {
	database := [][]driver.Value{{"app", int64(1)}}
	tests := []struct {
		name      string
		dialect   string
		statement string
		rows      [][]driver.Value
		err       error
	}{
		{
			name: "a missing procedure", dialect: "postgres", statement: "CALL p(1)",
			err: postgresError("42883", "procedure p(integer) does not exist", 6),
		},
		{
			name: "a missing schema", dialect: "postgres", statement: "CALL app.p(1)",
			err: postgresError("3F000", `schema "app" does not exist`, 6),
		},
		{
			name: "a value of another type", dialect: "postgres", statement: "CALL p('x')",
			err: postgresError("22P02", `invalid input syntax for type integer: "x"`, 8),
		},
		{
			name: "a subquery", dialect: "postgres", statement: "CALL p((SELECT 1))",
			err: postgresError("0A000", "cannot use subquery in CALL argument", 8),
		},
		{
			name: "a missing privilege", dialect: "postgres", statement: `CALL app."p"(1)`,
			err: postgresError("42501", "permission denied for procedure p", 0),
		},
		{
			name: "a block that does not parse", dialect: "yugabytedb", statement: "DO $$ BEGIN CALL p(); COMIT; END $$",
			err: postgresError("42601", `syntax error at or near "COMIT"`, 24),
		},
		{
			name: "a missing procedure", dialect: "cockroachdb", statement: "CALL p(1)",
			err: postgresError("42883", "unknown procedure: p()", 0),
		},
		{
			name: "a missing schema", dialect: "cockroachdb", statement: "CALL app.p(1)",
			err: postgresError("3F000", `schema "app" does not exist`, 0),
		},
		{
			name: "a call that is cut short", dialect: "cockroachdb", statement: "CALL p(1",
			err: postgresError("42601", "at or near \"EOF\": syntax error", 0),
		},
		{
			name: "a missing procedure", dialect: "mysql", statement: "CALL p(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1305, Message: "PROCEDURE app.p does not exist"},
		},
		{
			name: "a missing procedure of a named database", dialect: "mysql", statement: "CALL other.`p`(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1305, Message: "PROCEDURE other.p does not exist"},
		},
		{
			name: "too few arguments", dialect: "mariadb", statement: "CALL p()", rows: database,
			err: &mysqldriver.MySQLError{Number: 1318, Message: "Incorrect number of arguments for PROCEDURE app.p; expected 1, got 0"},
		},
		{
			name: "a missing privilege", dialect: "mysql", statement: "CALL p(1)", rows: [][]driver.Value{{"app", int64(0)}},
			err: &mysqldriver.MySQLError{Number: 1370, Message: "execute command denied to user 'low'@'%' for routine 'app.p'"},
		},
		{
			name: "a call that is cut short", dialect: "mysql", statement: "CALL p(1",
			err: &mysqldriver.MySQLError{Number: 1064, Message: "You have an error in your SQL syntax"},
		},
		{
			name: "a missing procedure", dialect: "sqlserver", statement: "EXEC dbo.p 1",
			err: tsqlError(mssql.Error{Number: 2812, Message: "Could not find stored procedure 'dbo.p'."}),
		},
		{
			name: "a missing database", dialect: "sqlserver", statement: "EXEC nodb.dbo.p 1",
			err: tsqlError(mssql.Error{Number: 911, Message: "Database 'nodb' does not exist."}),
		},
		{
			name: "a missing privilege", dialect: "sqlserver", statement: "EXEC p 1", rows: [][]driver.Value{{"dbo"}},
			err: tsqlError(mssql.Error{
				Number: 229, Message: "The EXECUTE permission was denied on the object 'p', database 'app', schema 'dbo'.",
				ProcName: "p", LineNo: 1,
			}),
		},
		{
			name: "a missing privilege on a procedure the account cannot see", dialect: "sqlserver", statement: "EXEC p 1",
			rows: [][]driver.Value{{""}},
			err: tsqlError(mssql.Error{
				Number: 229, Message: "The EXECUTE permission was denied on the object 'p', database 'app', schema 'dbo'.",
				ProcName: "p", LineNo: 1,
			}),
		},
		{
			name: "a missing privilege in a named schema", dialect: "sqlserver", statement: "EXEC etl.[p] 1",
			err: tsqlError(mssql.Error{
				Number: 229, Message: "The EXECUTE permission was denied on the object 'p', database 'app', schema 'etl'.",
				ProcName: "etl.p", LineNo: 1,
			}),
		},
		{
			name: "a missing argument of the one procedure with the name", dialect: "sqlserver", statement: "EXEC p",
			rows: [][]driver.Value{{int64(1)}},
			err:  tsqlError(mssql.Error{Number: 201, Message: "Procedure or function 'p' expects parameter '@a'.", ProcName: "p"}),
		},
		{
			name: "a missing argument", dialect: "sqlserver", statement: "EXEC dbo.p",
			err: tsqlError(mssql.Error{Number: 201, Message: "Procedure or function 'p' expects parameter '@a'.", ProcName: "dbo.p"}),
		},
		{
			name: "rows of a missing procedure", dialect: "sqlserver", statement: "INSERT INTO led EXEC p",
			err: tsqlError(mssql.Error{Number: 2812, Message: "Could not find stored procedure 'p'."}),
		},
		{
			name: "a block that does not parse", dialect: "sqlserver",
			statement: "BEGIN INSERT INTO led VALUES (1); INSERT INTO led VALUS (1); END",
			rows:      [][]driver.Value{{int64(102)}, {int64(11501)}},
			err:       tsqlError(mssql.Error{Number: 102, Message: "Incorrect syntax near 'VALUS'."}),
		},
		{
			name: "a missing procedure", dialect: "oracle", statement: "CALL p(1)",
			err: &network.OracleError{ErrCode: 6576, ErrMsg: "ORA-06576: not a valid function or procedure name"},
		},
		{
			name: "a block that does not compile", dialect: "oracle", statement: "BEGIN p(1); END;",
			err: &network.OracleError{ErrCode: 6550, ErrMsg: "ORA-06550: line 1, column 7:\nPLS-00201: identifier 'P' must be declared"},
		},
		{
			name: "a value that is not a number", dialect: "oracle", statement: "CALL app.p(-1, 'x');",
			err: &network.OracleError{ErrCode: 1722, ErrMsg: "ORA-01722: invalid number"},
		},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(ranNothing(c, test.dialect, test.statement, test.rows, test.err), qt.IsTrue)
		})
	}
}

// An error that can also come from inside a procedure proves nothing.
func TestRefusals_FailureInside(t *testing.T) {
	database := [][]driver.Value{{"app", int64(1)}}
	tests := []struct {
		name      string
		dialect   string
		statement string
		rows      [][]driver.Value
		err       error
	}{
		{
			name: "a missing table in a procedure", dialect: "postgres", statement: "CALL p(1)",
			err: &pgconn.PgError{Code: "42P01", Where: "PL/pgSQL function p() line 1 at SQL statement", InternalQuery: "INSERT INTO led", Position: 13},
		},
		{
			name: "a class no text explains", dialect: "postgres", statement: "CALL p(1)",
			err: postgresError("57014", "canceling statement due to user request", 6),
		},
		{
			name: "a missing privilege on a table", dialect: "postgres", statement: "CALL p(1)",
			err: postgresError("42501", "permission denied for table led", 0),
		},
		{name: "another error", dialect: "postgres", statement: "CALL p(1)", err: errors.New("write: broken pipe")},
		{
			name: "a missing procedure that another one calls", dialect: "cockroachdb", statement: "CALL p(1)",
			err: postgresError("42883", "unknown procedure: q()", 0),
		},
		{
			name: "a missing schema that the call does not name", dialect: "cockroachdb", statement: "CALL p(1)",
			err: postgresError("3F000", `schema "app" does not exist`, 0),
		},
		{
			name: "a syntax error of a complete call", dialect: "cockroachdb", statement: "CALL p(1)",
			err: postgresError("42601", "syntax error", 0),
		},
		{
			name: "a missing procedure that another one calls", dialect: "mysql", statement: "CALL p(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1305, Message: "PROCEDURE app.q does not exist"},
		},
		{
			name: "a longer name", dialect: "mysql", statement: "CALL p(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1305, Message: "PROCEDURE app.p_2 does not exist"},
		},
		{
			name: "a missing privilege on a longer name", dialect: "postgres", statement: "CALL p(1)",
			err: postgresError("42501", "permission denied for procedure app.p", 0),
		},
		{
			name: "a missing function of the same name", dialect: "mysql", statement: "CALL p(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1305, Message: "FUNCTION app.p does not exist"},
		},
		{
			name: "the same name in another database", dialect: "mariadb", statement: "CALL p(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1305, Message: "PROCEDURE other.p does not exist"},
		},
		{
			name: "no selected database", dialect: "mysql", statement: "CALL p(1)", rows: [][]driver.Value{{nil, int64(0)}},
			err: &mysqldriver.MySQLError{Number: 1305, Message: "PROCEDURE app.p does not exist"},
		},
		{
			name: "another number of arguments of a function of the same name", dialect: "mysql", statement: "CALL p(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1318, Message: "Incorrect number of arguments for FUNCTION app.p; expected 0, got 1"},
		},
		{
			name: "a missing privilege in a procedure the account sees", dialect: "mysql", statement: "CALL p(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1370, Message: "execute command denied to user 'low'@'%' for routine 'app.p'"},
		},
		{
			name: "a syntax error of a call with an empty server comment", dialect: "mysql", statement: "CALL p(1) /*! */;", rows: database,
			err: &mysqldriver.MySQLError{Number: 1064, Message: "You have an error in your SQL syntax"},
		},
		{
			name: "a syntax error of a call that a server comment names", dialect: "mariadb", statement: "CALL /*M!50000 p */ (1);", rows: database,
			err: &mysqldriver.MySQLError{Number: 1064, Message: "You have an error in your SQL syntax"},
		},
		{
			name: "a syntax error of a complete call", dialect: "mysql", statement: "CALL p(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1064, Message: "You have an error in your SQL syntax"},
		},
		{
			name: "a missing table", dialect: "mysql", statement: "CALL p(1)", rows: database,
			err: &mysqldriver.MySQLError{Number: 1146, Message: "Table 'app.p' doesn't exist"},
		},
		{
			name: "a missing procedure that another one calls", dialect: "sqlserver", statement: "EXEC p 1",
			err: tsqlError(mssql.Error{Number: 2812, Message: "Could not find stored procedure 'q'.", ProcName: "p", LineNo: 3}),
		},
		{
			name: "a missing argument of another procedure", dialect: "sqlserver", statement: "EXEC p 1",
			err: tsqlError(mssql.Error{Number: 201, Message: "Procedure or function 'q' expects parameter '@a'.", ProcName: "q"}),
		},
		{
			name: "a missing argument of the same name in another schema", dialect: "sqlserver", statement: "EXEC dbo.p",
			rows: [][]driver.Value{{int64(1)}},
			err:  tsqlError(mssql.Error{Number: 201, Message: "Procedure or function 'p' expects parameter '@a'.", ProcName: "etl.p"}),
		},
		{
			name: "a value for the same name in another schema", dialect: "sqlserver", statement: "EXEC p",
			rows: [][]driver.Value{{int64(1)}},
			err:  tsqlError(mssql.Error{Number: 8114, Message: "Error converting data type varchar to int.", ProcName: "etl.p"}),
		},
		{
			name: "a missing argument of one of two procedures", dialect: "sqlserver", statement: "EXEC p",
			rows: [][]driver.Value{{int64(2)}},
			err:  tsqlError(mssql.Error{Number: 201, Message: "Procedure or function 'p' expects parameter '@a'.", ProcName: "p"}),
		},
		{
			name: "a missing privilege on the same name in another schema", dialect: "sqlserver", statement: "EXEC dbo.p",
			rows: [][]driver.Value{{"dbo"}},
			err: tsqlError(mssql.Error{
				Number: 229, Message: "The EXECUTE permission was denied on the object 'p', database 'app', schema 'etl'.",
				ProcName: "etl.p", LineNo: 1,
			}),
		},
		{
			name: "a missing privilege on a name without its schema", dialect: "sqlserver", statement: "EXEC p",
			rows: [][]driver.Value{{"dbo"}},
			err: tsqlError(mssql.Error{
				Number: 229, Message: "The EXECUTE permission was denied on the object 'p', database 'app', schema 'etl'.",
				ProcName: "p", LineNo: 1,
			}),
		},
		{
			name: "a value that does not fit inside the procedure", dialect: "sqlserver", statement: "EXEC p 1",
			err: tsqlError(mssql.Error{Number: 8114, Message: "Error converting data type varchar to int.", ProcName: "p", LineNo: 4}),
		},
		{
			name: "a refused call and another error", dialect: "sqlserver", statement: "EXEC p 1",
			err: tsqlError(
				mssql.Error{Number: 208, Message: "Invalid object name 'led'.", ProcName: "p", LineNo: 2},
				mssql.Error{Number: 2812, Message: "Could not find stored procedure 'p'."}),
		},
		{
			name: "a syntax error that every path through the batch reaches", dialect: "sqlserver",
			statement: "BEGIN INSERT INTO led VALUES (1); INSERT INTO watched VALUES (1); END",
			rows:      [][]driver.Value{{int64(156)}, {int64(11501)}, {int64(11529)}},
			err:       tsqlError(mssql.Error{Number: 156, Message: "Incorrect syntax near the keyword 'FROM'."}),
		},
		{
			name: "a syntax error of a batch that parses", dialect: "sqlserver",
			statement: "BEGIN INSERT INTO led VALUES (1); EXEC(@text); END",
			err:       tsqlError(mssql.Error{Number: 102, Message: "Incorrect syntax near 'x'."}),
		},
		{
			name: "another syntax error than the server finds", dialect: "sqlserver",
			statement: "BEGIN INSERT INTO led VALUES (1); EXEC(@text); END",
			rows:      [][]driver.Value{{int64(156)}, {int64(11501)}},
			err:       tsqlError(mssql.Error{Number: 102, Message: "Incorrect syntax near 'x'."}),
		},
		{
			name: "a missing procedure that a block calls", dialect: "oracle", statement: "BEGIN run_text(1); END;",
			err: &network.OracleError{ErrCode: 6576, ErrMsg: "ORA-06576: not a valid function or procedure name\nORA-06512: at line 1"},
		},
		{
			name: "a value that a function computes", dialect: "oracle", statement: "CALL p(f());",
			err: &network.OracleError{ErrCode: 1722, ErrMsg: "ORA-01722: invalid number"},
		},
		{
			name: "a value that a function without parentheses computes", dialect: "oracle", statement: "CALL p(1, f)",
			err: &network.OracleError{ErrCode: 1722, ErrMsg: "ORA-01722: invalid number"},
		},
		{
			name: "a value of an argument the CALL leaves out of the text", dialect: "oracle", statement: "CALL p",
			err: &network.OracleError{ErrCode: 1722, ErrMsg: "ORA-01722: invalid number"},
		},
		{
			name: "a value that a quoted function computes", dialect: "oracle", statement: `CALL p("f")`,
			err: &network.OracleError{ErrCode: 1722, ErrMsg: "ORA-01722: invalid number"},
		},
		{
			name: "a text with no room for the line that ran", dialect: "oracle", statement: "CALL run_text(20)",
			err: &network.OracleError{ErrCode: 6550, ErrMsg: strings.Repeat("ORA-06550: line 1, column 7:\n", 72)},
		},
		{
			name: "a missing table", dialect: "oracle", statement: "BEGIN run_text(1); END;",
			err: &network.OracleError{ErrCode: 942, ErrMsg: "ORA-00942: table or view does not exist"},
		},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(ranNothing(c, test.dialect, test.statement, test.rows, test.err), qt.IsFalse)
		})
	}
}

// A rollback reports no error after a statement ended the transaction. The mark
// tells whether something committed it, and what ran tells whether code was there
// to write after it. committedRows is what the session answers about the mark.
func TestSQLServerRollbackSurvivors(t *testing.T) {
	conversion := tsqlError(mssql.Error{Number: 245, LineNo: 1})
	tests := []struct {
		name          string
		evidence      migratorext.RollbackEvidence
		committedRows int64
		known         bool
	}{
		{
			name:  "the transaction was open until the rollback",
			known: true,
			evidence: migratorext.RollbackEvidence{
				MarkState: migratorext.MarkHeld, Refused: "EXEC p", Failure: tsqlError(mssql.Error{Number: 547, ProcName: "p", LineNo: 3}),
			},
		},
		{
			name: "the server ended the transaction of plain statements", known: true,
			evidence: migratorext.RollbackEvidence{
				Ran:     []string{"INSERT INTO t VALUES (1)", "EXEC sp_rename 't', 'u'", "CREATE PROCEDURE p AS BEGIN COMMIT; THROW; END"},
				Refused: "INSERT INTO u VALUES ('x')", Failure: conversion,
			},
		},
		{
			name: "a procedure ended nothing", known: true,
			evidence: migratorext.RollbackEvidence{
				Ran: []string{"INSERT INTO t VALUES (1)", "EXEC p", "INSERT INTO t VALUES (2)"}, Held: 2,
				Refused: "INSERT INTO u VALUES ('x')", Failure: conversion,
			},
		},
		{
			name: "a second procedure was there to go on",
			evidence: migratorext.RollbackEvidence{
				Ran: []string{"EXEC p", "EXEC q"}, Held: 1, Refused: "INSERT INTO u VALUES ('x')", Failure: conversion,
			},
		},
		{
			name: "the session is in another transaction",
			evidence: migratorext.RollbackEvidence{
				MarkState: migratorext.MarkReplaced, Ran: []string{"INSERT INTO t VALUES (1)"},
				Refused: "INSERT INTO missing VALUES (1)", Failure: tsqlError(mssql.Error{Number: 208, LineNo: 1}),
			},
		},
		{
			name: "something committed the transaction", committedRows: 1,
			evidence: migratorext.RollbackEvidence{Refused: "INSERT INTO u VALUES ('x')", Failure: conversion},
		},
		{
			name:     "a procedure was there to go on",
			evidence: migratorext.RollbackEvidence{Refused: "EXEC p", Failure: tsqlError(mssql.Error{Number: 50001, ProcName: "p", LineNo: 4})},
		},
		{
			name:     "a procedure ran before the statement that failed",
			evidence: migratorext.RollbackEvidence{Ran: []string{"EXEC p"}, Refused: "INSERT INTO u VALUES ('x')", Failure: conversion},
		},
		{
			name:     "a procedure did not answer",
			evidence: migratorext.RollbackEvidence{Unanswered: []string{"EXEC p"}, Failure: errors.New("write: broken pipe")},
		},
		{
			name: "a trigger ended the transaction",
			evidence: migratorext.RollbackEvidence{
				Refused: "INSERT INTO t VALUES (1)", Failure: tsqlError(mssql.Error{Number: 3609, LineNo: 1}),
			},
		},
		{
			name: "a trigger raised the error",
			evidence: migratorext.RollbackEvidence{
				Refused: "INSERT INTO t VALUES (1)", Failure: tsqlError(mssql.Error{Number: 50000, ProcName: "watch", LineNo: 2}),
			},
		},
		{name: "Go code", evidence: migratorext.RollbackEvidence{Unread: true, Failure: conversion}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			db := dbtest.OpenOneConnection(c, func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
				return dbtest.QueryResult{Columns: []string{"rows"}, Rows: [][]driver.Value{{test.committedRows}}}, nil
			})
			test.evidence.Mark, test.evidence.Session = "7", session{db.SQL}

			kept, known := builtin.Lookup("sqlserver").RollbackSurvivors.Kept(c.Context(), nil, test.evidence)

			c.Assert(kept, qt.Equals, 0)
			c.Assert(known, qt.Equals, test.known)
		})
	}
}

// The mark is the number of the transaction, and it holds while the session
// answers with the same one.
func TestSQLServerTransactionMark(t *testing.T) {
	c := qt.New(t)
	id := int64(7)
	var refusal error
	db := dbtest.OpenOneConnection(c, func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
		return dbtest.QueryResult{Columns: []string{"id"}, Rows: [][]driver.Value{{id}}}, refusal
	})
	marks := builtin.Lookup("sqlserver").TransactionMark

	mark, err := marks.Place(c.Context(), session{db.SQL})

	c.Assert(err, qt.IsNil)
	c.Assert(mark, qt.Equals, "7")
	c.Assert(marks.State(c.Context(), session{db.SQL}, mark), qt.Equals, migratorext.MarkHeld)
	id = 8
	c.Assert(marks.State(c.Context(), session{db.SQL}, mark), qt.Equals, migratorext.MarkReplaced)
	refusal = errors.New("server does not have an active transaction")
	c.Assert(marks.State(c.Context(), session{db.SQL}, mark), qt.Equals, migratorext.MarkUnread)
}

// A session that runs no statement answers the mark with no row, and the error
// says which setting does that.
func TestSQLServerTransactionMark_ASessionWithoutRows(t *testing.T) {
	c := qt.New(t)
	db := dbtest.OpenOneConnection(c, func(string, []driver.NamedValue) (dbtest.QueryResult, error) {
		return dbtest.QueryResult{Columns: []string{"id"}}, nil
	})

	mark, err := builtin.Lookup("sqlserver").TransactionMark.Place(c.Context(), session{db.SQL})

	c.Assert(mark, qt.Equals, "")
	c.Assert(err, qt.ErrorIs, sql.ErrNoRows)
	c.Assert(err, qt.ErrorMatches, `mark the transaction of the migration: the session returns no rows, for example after SET NOEXEC ON .*`)
}

// The question about the transaction is a query of its own, so it follows only a
// statement that can end the transaction, and never one whose row count or error
// the file still reads.
func TestSQLServerTransactionMark_AskAfter(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		later     []string
		want      bool
	}{
		{name: "a call", statement: "EXEC p", later: []string{"INSERT INTO t VALUES (1)"}, want: true},
		{name: "the last call", statement: "EXEC p", want: true},
		{name: "computed text", statement: "EXEC sp_executesql N'DECLARE @s NVARCHAR(9) = N''x''; EXEC (@s);'", want: true},
		{name: "a plain statement", statement: "INSERT INTO t VALUES (1)"},
		{name: "a rename", statement: "EXEC sp_rename 't', 'u'"},
		{name: "a call before another call", statement: "EXEC p", later: []string{"EXEC q", "INSERT INTO t VALUES (1)"}},
		{name: "a call before a call further on", statement: "EXEC p", later: []string{"INSERT INTO t VALUES (1)", "EXEC q"}, want: true},
		{name: "a call before a rename", statement: "EXEC p", later: []string{"EXEC sp_rename 't', 'u'"}, want: true},
		{name: "a later read of the row count", statement: "EXEC p", later: []string{"DECLARE @n INT", "IF @@rowcount = 0 THROW 50001, 'no', 1"}},
		{name: "a later read of the error", statement: "EXEC p", later: []string{"IF @@ERROR <> 0 ROLLBACK"}},
		{
			name: "a later procedure that reads its own row count", statement: "EXEC p", want: true,
			later: []string{"CREATE PROCEDURE q AS BEGIN DELETE FROM t; RETURN @@ROWCOUNT; END"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(builtin.Lookup("sqlserver").TransactionMark.AskAfter(test.statement, test.later), qt.Equals, test.want)
		})
	}
}

// A caller that has the failure alone learns whether the rollback undid the
// transaction.
func TestRollbackTookAll(t *testing.T) {
	refused := errors.New("refused")
	tests := []struct {
		name    string
		dialect string
		failure error
		want    bool
	}{
		{name: "an engine that rolls schema statements back", dialect: "postgres", failure: refused, want: true},
		{name: "a refused statement", dialect: "sqlserver", failure: tsqlError(mssql.Error{Number: 2627}), want: true},
		{
			name: "a procedure that ended the transaction", dialect: "sqlserver",
			failure: tsqlError(mssql.Error{Number: 208}, mssql.Error{Number: 266}),
		},
		{
			name: "a trigger that ended the transaction", dialect: "sqlserver",
			failure: tsqlError(mssql.Error{Number: 3609}),
		},
		{
			name: "a refused rename", dialect: "sqlserver", want: true,
			failure: tsqlError(mssql.Error{Number: 15248, ProcName: "sp_rename", LineNo: 401}),
		},
		{name: "schema statements that stay", dialect: "cockroachdb", failure: refused},
		{name: "schema statements that stay", dialect: "yugabytedb", failure: refused},
	}
	for _, test := range tests {
		t.Run(test.dialect+"/"+test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(builtin.Lookup(test.dialect).RollbackTookAll(c.Context(), nil, test.failure), qt.Equals, test.want)
		})
	}
}
