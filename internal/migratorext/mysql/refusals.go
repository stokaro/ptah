package mysql

import (
	"context"
	"database/sql"
	"errors"

	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/internal/migratorext"
)

// refusals reads the answers of MySQL and MariaDB to a CALL. An error from
// inside the procedure has the same code and the same words as one about the
// CALL, and names the other procedure.
type refusals struct{}

// The answers about the CALL itself.
const (
	parseError        = 1064 // ER_PARSE_ERROR
	missingRoutine    = 1305 // ER_SP_DOES_NOT_EXIST
	argumentCount     = 1318 // ER_SP_WRONG_NO_OF_ARGS
	routinePrivileges = 1370 // ER_PROCACCESS_DENIED_ERROR
)

// RanNothing reports a CALL of a procedure that does not exist, that takes
// another number of arguments or that the account may not execute, where the
// message names the called procedure with its database, and a CALL whose text is
// cut short. A CALL that is complete can also get a syntax error from a
// statement the procedure prepares.
func (refusals) RanNothing(ctx context.Context, q migratorext.Queryer, failed migratorext.FailedStatement) bool {
	answer, ok := errors.AsType[*mysqldriver.MySQLError](failed.Err)
	if !ok {
		return false
	}
	call, ok := migratorext.ReadCall(failed.Tokens)
	if !ok {
		return false
	}
	switch answer.Number {
	case parseError:
		return !call.Complete
	case missingRoutine, argumentCount, routinePrivileges:
	default:
		return false
	}
	var database sql.NullString
	if len(call.Name) > 1 {
		database.String = call.Name[len(call.Name)-2]
	} else if err := q.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&database); err != nil || !database.Valid {
		return false
	}
	named := database.String + "." + call.Routine()
	if answer.Number == missingRoutine {
		// A function the procedure calls can have the procedure's name.
		named = "PROCEDURE " + named
	}
	return migratorext.NamedIn(answer.Message, named)
}
