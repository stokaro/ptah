// Package pgworkload runs the sessions of a test workload on PostgreSQL. It
// states the dialect it serves, and migration/internal/workload/sessions lists
// it.
package pgworkload

import (
	"context"
	"database/sql"
	"database/sql/driver"

	"github.com/jackc/pgx/v5/stdlib"

	"ptah.run/core/platform"
	"ptah.run/internal/connector/pgconnect"
)

// Dialect is the canonical dialect the package serves.
const Dialect = platform.Postgres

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
