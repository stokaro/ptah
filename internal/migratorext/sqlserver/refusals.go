package sqlserver

import (
	"context"
	"errors"
	"slices"
	"strings"

	mssql "github.com/microsoft/go-mssqldb"

	"ptah.run/core/platform"
	"ptah.run/core/sqlutil"
	"ptah.run/internal/migratorext"
	"ptah.run/internal/sqlserverbatch"
)

// refusals reads the answers of SQL Server to a batch that can commit a part of
// its work.
type refusals struct{}

// The answers about the call of a procedure.
const (
	missingArgument   = 201
	permissionDenied  = 229
	missingDatabase   = 911
	missingProcedure  = 2812
	argumentType      = 8114
	tooManyArguments  = 8144
	unknownParameter  = 8145
	batchDoesNotParse = 11501
	everyPathFails    = 11529
)

// parserErrors are the errors the parser gives for a whole batch, before the
// server runs a statement of it: 102, 105 and 156 (syntax), 134 (a variable is
// declared twice), 174 and 195 (a built-in function), and 4145 (a condition is
// missing).
//
// Measured on SQL Server 2022: each of them came before a CREATE TABLE at the
// start of its batch, while 108, 207 and 208 can come after it, because the
// server compiles a statement again when a table it reads has changed.
var parserErrors = []int32{102, 105, 134, 156, 174, 195, 4145}

// RanNothing reports a batch that is one call of a procedure the server did not
// start, and a batch the server cannot parse.
func (refusals) RanNothing(ctx context.Context, q migratorext.Queryer, failed migratorext.FailedStatement) bool {
	answer, ok := errors.AsType[mssql.Error](failed.Err)
	if !ok {
		return false
	}
	answers := answer.All
	if len(answers) == 0 {
		answers = []mssql.Error{answer}
	}
	if procedure, ok := sqlserverbatch.CalledProcedure(failed.Text); ok && !slices.ContainsFunc(answers, func(one mssql.Error) bool {
		return !refusesCall(ctx, q, one, procedure)
	}) {
		return true
	}
	return !slices.ContainsFunc(answers, func(one mssql.Error) bool { return !slices.Contains(parserErrors, one.Number) }) &&
		doesNotParse(ctx, q, failed.Text, answers)
}

// refusesCall reports whether answer is about the call of procedure rather than
// about a statement the procedure runs. An error from inside a procedure names
// the procedure it came from and the line, and an error of the text an EXEC runs
// names neither, so each error has to name the called procedure too.
//
// The server gives the name of the called procedure as the calling statement
// writes it, measured on SQL Server 2022: refresh for EXEC refresh and
// etl.refresh for EXEC etl.refresh. So the names are compared whole. A name
// without a schema is found in the default schema of the account, and a
// procedure WITH EXECUTE AS runs as another account, so such a name is the
// call's only where it can mean no other procedure.
//
// A procedure that calls itself with wrong arguments gives the same answer as
// the call.
func refusesCall(ctx context.Context, q migratorext.Queryer, answer mssql.Error, procedure []string) bool {
	name := strings.Join(procedure, ".")
	switch answer.Number {
	case missingProcedure:
		return answer.ProcName == "" && migratorext.NamedIn(answer.Message, name)
	case missingDatabase:
		return answer.ProcName == "" && len(procedure) == 3 && migratorext.NamedIn(answer.Message, procedure[0])
	case permissionDenied:
		return answer.ProcName == name && migratorext.NamedIn(answer.Message, procedure[len(procedure)-1]) &&
			(len(procedure) > 1 || deniesCalled(ctx, q, answer, name))
	case missingArgument, argumentType, tooManyArguments, unknownParameter:
		return answer.ProcName == name && answer.LineNo == 0 && (len(procedure) > 1 || namesOne(ctx, q, name))
	default:
		return false
	}
}

// calledSchemaQuery finds the schema of the procedure a name without a schema
// calls. An account sees every procedure it may run, so an empty answer means
// that the call entered none.
const calledSchemaQuery = `SELECT COALESCE(OBJECT_SCHEMA_NAME(OBJECT_ID(QUOTENAME(?))), '')`

// deniesCalled reports whether answer denies the procedure that name calls, and
// not one of the same name in another schema. The message names the schema of
// the denied one.
func deniesCalled(ctx context.Context, q migratorext.Queryer, answer mssql.Error, name string) bool {
	var schema string
	if err := q.QueryRowContext(ctx, sqlutil.Rebind(platform.SQLServer, calledSchemaQuery), name).Scan(&schema); err != nil {
		return false
	}
	return schema == "" || strings.Contains(answer.Message, "schema '"+schema+"'")
}

// sameNameQuery counts the procedures of a name, and the synonyms, which can
// stand for one. It counts none for an account that may not see every object of
// the database, because one it cannot see can have the name too.
const sameNameQuery = `SELECT COUNT(*) FROM sys.all_objects
WHERE name = ? AND type IN ('P', 'PC', 'RF', 'SN', 'X') AND HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'VIEW DEFINITION') = 1`

// namesOne reports whether the database holds one procedure called name.
func namesOne(ctx context.Context, q migratorext.Queryer, name string) bool {
	var count int
	err := q.QueryRowContext(ctx, sqlutil.Rebind(platform.SQLServer, sameNameQuery), name).Scan(&count)
	return err == nil && count == 1
}

// describeQuery has the server compile a batch, which is its argument and does
// not run.
const describeQuery = `SELECT error_number FROM sys.dm_exec_describe_first_result_set(?, NULL, 0) WHERE error_number IS NOT NULL`

// doesNotParse asks the server whether batch fails to compile with answers. A
// trigger or an EXEC can raise a parser's error after the batch ran in part: the
// server then says about the batch that every path through it fails, and not that
// it does not parse.
func doesNotParse(ctx context.Context, q migratorext.Queryer, batch string, answers []mssql.Error) bool {
	rows, err := q.QueryContext(ctx, sqlutil.Rebind(platform.SQLServer, describeQuery), batch)
	if err != nil {
		return false
	}
	defer rows.Close()
	var numbers []int32
	for rows.Next() {
		var number int32
		if err := rows.Scan(&number); err != nil {
			return false
		}
		numbers = append(numbers, number)
	}
	if rows.Err() != nil || slices.Contains(numbers, everyPathFails) {
		return false
	}
	at := slices.Index(numbers, batchDoesNotParse)
	return at > 0 && !slices.ContainsFunc(numbers[:at], func(number int32) bool {
		return !slices.ContainsFunc(answers, func(one mssql.Error) bool { return one.Number == number })
	})
}

// survivors reads what stays of a file whose transaction a procedure ended.
type survivors struct{}

// transactionCount is the error of a procedure that returned with another
// number of open transactions than it was called with.
const transactionCount = 266

// Kept says that a rollback took the whole body, unless a statement of it ended
// the transaction itself. Whether that statement committed what ran before it
// or took it back is then not known.
//
// Measured on SQL Server 2022: a procedure that inserts a row, commits and then
// fails leaves the row, and the rollback after it reports no error.
func (survivors) Kept(_ context.Context, _ migratorext.Queryer, evidence migratorext.RollbackEvidence) (kept int, known bool) {
	answer, ok := errors.AsType[mssql.Error](evidence.Failure)
	if !ok {
		return 0, true
	}
	return 0, answer.Number != transactionCount && !slices.ContainsFunc(answer.All, func(one mssql.Error) bool {
		return one.Number == transactionCount
	})
}
