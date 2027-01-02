// Package pgworkload runs the sessions of a test workload on PostgreSQL. It
// states the dialect it serves, and migration/internal/workload/sessions lists
// it.
package pgworkload

import (
	"context"
	"database/sql"

	"ptah.run/core/platform"
	"ptah.run/internal/connector/pgconnect"
)

// Dialect is the canonical dialect the package serves.
const Dialect = platform.Postgres

// Settle rolls back a transaction the last statement left open. The driver knows
// the state from the server's last message, so a statement that left none open
// costs no round trip.
func Settle(ctx context.Context, session *sql.Conn) error {
	_, err := pgconnect.Service{}.RollbackOperatorTransaction(ctx, session)
	return err
}
