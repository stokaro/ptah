package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"

	"ptah.run/internal/migratorext"
)

// refusals reads the answers of PostgreSQL and YugabyteDB to a CALL or a DO.
//
// Measured on PostgreSQL 18: an error the server found while it read the
// statement carries a position in the text it was sent, and no context. An
// error from inside a procedure or a block carries a context, and a position
// in the inner query instead.
type refusals struct{}

// refusedClasses are the SQLSTATE classes of an error in the text of a
// statement: 0A (feature not supported, such as a subquery in a CALL), 22 (a
// literal that does not fit its type), 3F (a schema that does not exist) and
// 42 (syntax, names, types and privileges).
var refusedClasses = map[string]bool{"0A": true, "22": true, "3F": true, "42": true}

// RanNothing reports an error the server found in the statement's own text, or
// a CALL of a procedure the role may not execute. The refusal of the privilege
// has no position, so its message has to name the procedure.
func (refusals) RanNothing(_ context.Context, _ migratorext.Queryer, failed migratorext.FailedStatement) bool {
	answer, ok := errors.AsType[*pgconn.PgError](failed.Err)
	if !ok || answer.Where != "" || answer.InternalQuery != "" {
		return false
	}
	if answer.Position > 0 {
		return len(answer.Code) == 5 && refusedClasses[answer.Code[:2]]
	}
	call, ok := migratorext.ReadCall(failed.Tokens)
	return ok && answer.Code == insufficientPrivilege && call.NamedIn(answer.Message)
}

// cockroachRefusals reads the answers of CockroachDB, which sends no position,
// and a context only for some errors from inside a procedure. So the message
// has to name the procedure or the schema the statement calls. A procedure
// cannot call a missing one here: the server resolves the names of a body when
// it creates it.
type cockroachRefusals struct{}

// RanNothing reports a CALL of a procedure that does not exist (42883), that is
// a function (42809) or that the role may not execute (42501), one in a schema
// that does not exist (3F000), and one whose text is cut short (42601).
func (cockroachRefusals) RanNothing(_ context.Context, _ migratorext.Queryer, failed migratorext.FailedStatement) bool {
	answer, ok := errors.AsType[*pgconn.PgError](failed.Err)
	if !ok || answer.Where != "" {
		return false
	}
	call, ok := migratorext.ReadCall(failed.Tokens)
	if !ok {
		return false
	}
	switch answer.Code {
	case "42601":
		return !call.Complete
	case "42883", "42809", insufficientPrivilege:
		return call.NamedIn(answer.Message)
	case "3F000":
		return len(call.Name) > 1 && migratorext.NamedIn(answer.Message, call.Name[len(call.Name)-2])
	default:
		return false
	}
}
