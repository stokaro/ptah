package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"strings"

	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/internal/migratorext"
)

// refusals reads the answers of MySQL and MariaDB to a CALL. An error from
// inside the procedure has the same code and the same words as one about the
// CALL, and names the routine it is about. That can be a function with the name
// of the procedure.
type refusals struct{}

// The answers about the CALL itself.
const (
	parseError        = 1064 // ER_PARSE_ERROR
	missingRoutine    = 1305 // ER_SP_DOES_NOT_EXIST
	argumentCount     = 1318 // ER_SP_WRONG_NO_OF_ARGS
	routinePrivileges = 1370 // ER_PROCACCESS_DENIED_ERROR
)

// calledProcedureQuery reads the selected database, and how many procedures the
// account sees under the called name. An account sees a routine it may execute.
const calledProcedureQuery = `SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.ROUTINES
WHERE ROUTINE_TYPE = 'PROCEDURE' AND LOWER(ROUTINE_SCHEMA) = LOWER(COALESCE(NULLIF(?, ''), DATABASE()))
AND LOWER(ROUTINE_NAME) = LOWER(?))`

// RanNothing reports a CALL of a procedure that does not exist, that takes
// another number of arguments or that the account may not execute, where the
// message names the called procedure with its database, and a CALL whose text is
// cut short. A CALL that is complete can also get a syntax error from a
// statement the procedure prepares.
//
// The refusal for a privilege does not say whether it is about a procedure or a
// function. Measured on MySQL 26.10 and MariaDB 12.3: a procedure that called a
// function of its own name, which its definer may not execute, committed a row
// and gave the same words as a CALL that was refused. So the refusal counts
// only where the account does not see the procedure, and so did not enter it.
//
// A comment such as /*! ... */ holds text that the server runs and that is not
// among the tokens, so a CALL with one is not judged.
func (refusals) RanNothing(ctx context.Context, q migratorext.Queryer, failed migratorext.FailedStatement) bool {
	answer, ok := errors.AsType[*mysqldriver.MySQLError](failed.Err)
	if !ok {
		return false
	}
	call, ok := migratorext.ReadCall(failed.Tokens)
	if !ok || strings.Contains(failed.Text, "/*!") || strings.Contains(failed.Text, "/*M!") {
		return false
	}
	switch answer.Number {
	case parseError:
		return !call.Complete
	case missingRoutine, argumentCount, routinePrivileges:
	default:
		return false
	}
	if len(call.Name) == 0 {
		return false
	}
	database := ""
	if len(call.Name) > 1 {
		database = call.Name[len(call.Name)-2]
	}
	var selected sql.NullString
	var visible int64
	if err := q.QueryRowContext(ctx, calledProcedureQuery, database, call.Routine()).Scan(&selected, &visible); err != nil {
		return false
	}
	database = cmp.Or(database, selected.String)
	if database == "" {
		return false
	}
	if answer.Number == routinePrivileges {
		return visible == 0 && migratorext.NamedIn(answer.Message, database+"."+call.Routine())
	}
	return migratorext.NamedIn(answer.Message, "PROCEDURE "+database+"."+call.Routine())
}
