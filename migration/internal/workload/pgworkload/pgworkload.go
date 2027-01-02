// Package pgworkload runs the sessions of a test workload on PostgreSQL. It
// states the dialect it serves, and migration/internal/workload/sessions lists
// it.
package pgworkload

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/connector/pgconnect"
)

// Dialect is the canonical dialect the package serves.
const Dialect = platform.Postgres

// Identify returns the process that serves session, and the function that waits
// for the process to end once one of its statements was cut off. The driver asks
// the server to cancel such a statement and closes the connection after it, both
// in the background, so a program that exits at once can leave the statement
// running with its locks.
//
// The driver is done when the server closed its side, which a server process does
// as it ends, or when 15 seconds have passed. It does not say which, so ctx has to
// end before that, and a wait that ends with ctx is an error. A network that breaks
// the connection reads like a server that closed it.
func Identify(_ context.Context, session *sql.Conn) (int, func(context.Context, *dbschema.DatabaseConnection) error, error) {
	var conn *pgconn.PgConn
	err := session.Raw(func(raw any) error {
		pgx, ok := raw.(*stdlib.Conn)
		if !ok {
			return fmt.Errorf("read the server process of a %T", raw)
		}
		conn = pgx.Conn().PgConn()
		return nil
	})
	if err != nil {
		return 0, nil, err
	}
	return int(conn.PID()), func(ctx context.Context, _ *dbschema.DatabaseConnection) error {
		select {
		case <-conn.CleanupDone():
			return nil
		default:
		}
		select {
		case <-conn.CleanupDone():
			return nil
		case <-ctx.Done():
			return fmt.Errorf("the server did not close the connection: %w", ctx.Err())
		}
	}, nil
}

// Settle rolls back a transaction the last statement left open. The driver knows
// the state from the server's last message, so a statement that left none open
// costs no round trip. A connection the server closed is an error: the driver
// closes its side too, and reports no open transaction on it.
func Settle(ctx context.Context, session *sql.Conn) error {
	if _, err := (pgconnect.Service{}).RollbackOperatorTransaction(ctx, session); err != nil {
		return err
	}
	return session.Raw(func(raw any) error {
		if conn, ok := raw.(*stdlib.Conn); ok && conn.Conn().IsClosed() {
			return driver.ErrBadConn
		}
		return nil
	})
}
