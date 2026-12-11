// Package pgscratch removes a PostgreSQL database a test case ran in while
// other sessions may still be connected to it. migration/internal/scratchdb
// drops every PostgreSQL scratch database through it.
//
// PostgreSQL refuses to drop a database another session is using, and a case
// can leave one: a session the test itself opened, or the backend of a
// statement the run canceled, which the server has not ended yet. A plain DROP
// DATABASE then fails and the database stays on the server.
package pgscratch

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/dbschema"
)

// Dialect is the canonical dialect this package serves.
const Dialect = platform.Postgres

// forceDropVersion is the first server_version_num whose DROP DATABASE
// accepts WITH (FORCE).
const forceDropVersion = 130000

// Drop removes the database name on the server conn is connected to, ending
// every other session connected to it. name must be an identifier the caller
// generated; it is quoted, not validated.
//
// From PostgreSQL 13 the server ends those sessions itself, in the drop. On an
// older server Drop ends the other client sessions first and then drops, and a
// session that connects between the two statements still makes the drop fail.
// Either way the role needs the right to end the other sessions: superuser,
// membership in their role, or pg_signal_backend.
func Drop(ctx context.Context, conn *dbschema.DatabaseConnection, name string) error {
	var version int
	if err := conn.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
		return fmt.Errorf("read the server version: %w", err)
	}
	quoted := `"` + name + `"`
	if version >= forceDropVersion {
		if _, err := conn.ExecContext(ctx, "DROP DATABASE "+quoted+" WITH (FORCE)"); err != nil {
			return fmt.Errorf("drop database %s: %w", name, err)
		}
		return nil
	}
	// Only client sessions are ended. DROP DATABASE ends an autovacuum worker
	// in the database itself, and a role that is neither a superuser nor a
	// member of pg_signal_backend may not signal one, so including it would
	// fail the statement before the drop runs. DROP DATABASE also waits a few seconds for an ended session to
	// exit, so the drop that follows sees the sessions gone. backend_type is
	// in pg_stat_activity from PostgreSQL 10.
	const terminate = `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
WHERE datname = $1 AND pid <> pg_backend_pid() AND backend_type = 'client backend'`
	if _, err := conn.ExecContext(ctx, terminate, name); err != nil {
		return fmt.Errorf("end the sessions connected to database %s: %w", name, err)
	}
	if _, err := conn.ExecContext(ctx, "DROP DATABASE "+quoted); err != nil {
		return fmt.Errorf("drop database %s: %w", name, err)
	}
	return nil
}
