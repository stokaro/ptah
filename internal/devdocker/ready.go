package devdocker

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/sqlident"
)

// Connectable is the default readiness probe: it opens the provisioned URL with
// the same connector every consumer of a dev database uses, and closes it again.
//
// Readiness is deliberately not a port check or a container-status check. A
// PostgreSQL image accepts TCP connections while it is still initializing and a
// MySQL image reports its container healthy before the database named in the
// URL exists, so both would hand the caller a database that then fails its first
// statement. Opening the URL that the caller will open is the only probe that
// answers the question actually being asked.
//
// A MySQL-family URL that names no database is probed as the whole server, as
// an image the URL names is probed; see [Spec.ReadyURL].
func Connectable(ctx context.Context, rawURL string) error {
	conn, err := dbschema.ConnectToServer(ctx, rawURL)
	if err != nil {
		return err
	}
	return conn.Close()
}

// CreateDatabase uses the engine's existence query or the PostgreSQL
// catalog for a server that cannot create a database conditionally.
func CreateDatabase(ctx context.Context, serverURL, dialect, database string) (err error) {
	conn, err := dbschema.ConnectToServer(ctx, serverURL)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	quoted := sqlident.Quote(dialect, database)
	described, _ := platform.Lookup(dialect)
	query := described.Atlas.DockerDatabaseExists
	if query == "" && described.Schemas.Selection != descriptor.SchemaSelectionSearchPath {
		// #nosec G202 -- the database name is quoted through sqlident.
		_, err = conn.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS "+quoted)
		return err
	}
	if query == "" {
		query = "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)"
	}
	var exists bool
	if err := conn.QueryRowContext(ctx, query, database).Scan(&exists); err != nil {
		return fmt.Errorf("look up database %q: %w", database, err)
	}
	if exists {
		return nil
	}
	// #nosec G202 -- the database name is quoted through sqlident.
	_, err = conn.ExecContext(ctx, "CREATE DATABASE "+quoted)
	return err
}

// RunBaseline is the default [BaselineRunner]. It splits baseline into
// statements for dialect and runs them in order on one connection, stopping at
// the first the server refuses. A baseline holding only comments runs nothing.
func RunBaseline(ctx context.Context, rawURL, dialect, baseline string) (err error) {
	conn, err := dbschema.ConnectToServer(ctx, rawURL)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	for i, statement := range sqlutil.SplitStatementsWithoutCommentsForDialect(baseline, dialect) {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("baseline statement %d: %w", i+1, err)
		}
	}
	return nil
}
