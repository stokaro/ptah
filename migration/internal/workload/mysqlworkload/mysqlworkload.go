// Package mysqlworkload runs the sessions of a test workload on MySQL. It states
// the dialect it serves, and migration/internal/workload/sessions lists it.
package mysqlworkload

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"

	mysqldriver "github.com/go-sql-driver/mysql"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
)

// Dialect is the canonical dialect the package serves.
const Dialect = platform.MySQL

// erNoSuchThread answers a KILL of a session that is gone.
const erNoSuchThread = 1094

// Identify returns the number the server gives session, and the function that
// ends the session from another connection once one of its statements was cut
// off. A canceled statement closes the client's side of the connection, and the
// server reads that only when it has an answer to send: until then the statement
// runs and the session keeps its metadata locks. The server gives no number
// twice, so a session that ended by itself is told from the others.
func Identify(ctx context.Context, session *sql.Conn) (int, func(context.Context, *dbschema.DatabaseConnection) error, error) {
	var id int
	if err := session.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
		return 0, nil, fmt.Errorf("read the connection id: %w", err)
	}
	return id, func(ctx context.Context, other *dbschema.DatabaseConnection) error {
		_, err := other.ExecContext(ctx, "KILL "+strconv.Itoa(id))
		if server, ok := errors.AsType[*mysqldriver.MySQLError](err); ok && server.Number == erNoSuchThread {
			return nil
		}
		return err
	}, nil
}

// Settle rolls back a transaction the last statement left open. The driver keeps
// the transaction state to itself, so the statement is sent every time. With
// nothing open it does nothing.
func Settle(ctx context.Context, session *sql.Conn) error {
	_, err := session.ExecContext(ctx, "ROLLBACK")
	return err
}
