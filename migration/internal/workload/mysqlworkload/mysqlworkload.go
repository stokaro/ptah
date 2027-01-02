// Package mysqlworkload runs the sessions of a test workload on MySQL. It states
// the dialect it serves, and migration/internal/workload/sessions lists it.
package mysqlworkload

import (
	"context"
	"database/sql"

	"ptah.run/core/platform"
)

// Dialect is the canonical dialect the package serves.
const Dialect = platform.MySQL

// Settle rolls back a transaction the last statement left open. The driver keeps
// the transaction state to itself, so the statement is sent every time. With
// nothing open it does nothing.
func Settle(ctx context.Context, session *sql.Conn) error {
	_, err := session.ExecContext(ctx, "ROLLBACK")
	return err
}
