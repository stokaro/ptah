package dbschema

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/sqlrunner"
)

// ResolveNamesAs returns the pinned session dc with its unqualified names
// resolving as they resolve on the session like describes. The server's
// search path is set to like's, and the returned connection's reader and
// writer describe the database relative to like's default schema, so a name
// the reader leaves unqualified is one the session resolves to that schema.
//
// A rehearsal needs it when the dev database and the target resolve one
// unqualified name to two schemas. Measured on PostgreSQL 18 with a role
// `rebase` whose search_path is the default `"$user", public`:
// current_schema() is `rebase` in a database that holds schema `rebase`, and
// `public` in a sibling database that does not. A plan for the first names an
// object of `rebase` without a schema, and the second session would create
// it in `public`.
//
// Only an engine that resolves names along a search path can move the
// resolution, and only on a session pinned by [DatabaseConnection.WithSession]:
// the setting belongs to the physical session, which WithSession discards when
// its callback returns, so it reaches no other user of the pool. Any other
// connection is refused, and so is a like that names no schema. dc itself is
// not changed, but the setting is its session's, so dc resolves names as the
// returned connection does once this returns without an error.
func (dc *DatabaseConnection) ResolveNamesAs(ctx context.Context, like catalog.ServerInfo) (*DatabaseConnection, error) {
	if dc == nil || !dc.pinned || dc.session == nil {
		return nil, errors.New("moving name resolution requires a pinned database session")
	}
	info, path, err := dc.namesOf(like)
	if err != nil {
		return nil, err
	}
	if _, err := dc.session.ExecContext(ctx, "SET search_path TO "+path); err != nil {
		return nil, fmt.Errorf("set the session's search_path: %w", err)
	}
	moved := *dc
	moved.info = info
	moved.newReader, moved.newWriter = dc.factoriesFor(moved.info)
	moved.reader = moved.newReader(dc.runner)
	moved.writer = moved.newWriter(dc.runner, dc.session)
	moved.executor = nil
	if dc.writer != nil && dc.writer.IsDryRun() {
		moved.writer.SetDryRun(true)
	}
	return &moved, nil
}

// namesOf is what dc says of its server with names resolving as like resolves
// them, and that search path as a SET statement writes it.
func (dc *DatabaseConnection) namesOf(like catalog.ServerInfo) (catalog.ServerInfo, string, error) {
	described, _ := platform.Lookup(dc.info.Dialect)
	if described.Schemas.Selection != descriptor.SchemaSelectionSearchPath {
		return catalog.ServerInfo{}, "", fmt.Errorf("dialect %q does not resolve names along a search path", dc.info.Dialect)
	}
	if dc.factoriesFor == nil {
		return catalog.ServerInfo{}, "", errors.New("database connection does not support session rebinding")
	}
	schema := like.Schema
	if schema == "" {
		return catalog.ServerInfo{}, "", errors.New("moving name resolution requires a schema to resolve names in")
	}
	path := slices.Clone(like.IdentifierSemantics.SearchPath)
	if !slices.Contains(path, schema) {
		path = append([]string{schema}, path...)
	}
	quoted := make([]string, 0, len(path))
	for _, name := range path {
		quoted = append(quoted, sqlident.Ident(dc.info.Dialect, name))
	}
	info := dc.info
	info.Schema = schema
	info.IdentifierSemantics = dc.info.IdentifierSemantics.Clone()
	info.IdentifierSemantics.DefaultSchema = schema
	info.IdentifierSemantics.SearchPath = path
	return info, strings.Join(quoted, ", "), nil
}

// ErrNamesNotMoved is the error of [DatabaseConnection.ReadSchemaNamedAs] on a
// connection whose session cannot be told where to look for a name.
var ErrNamesNotMoved = errors.New("the connection cannot name each object it reads with its schema")

// ReadSchemaNamedAs reads schemas, as [ReadSchemaWithSchemasContext] does, for a
// comparison with a read over like, and returns the read with what it says of
// the server, whose URL, schema and search path are those of like.
//
// It is for the read of one database whose definitions a plan runs on another
// one. An object of like's schema is reported without a schema where a read over
// like reports it so, and the two sides pair.
//
// In the text of a definition, every name has its schema: in a default, a CHECK,
// an index, a policy, a trigger, a view body and the type of a column. A server
// that resolves names along a search path prints a name without its schema where
// the path finds it, and the same text can name another object in the session
// that runs the plan. Printed under the search path b, the default
// nextval('b.sq') is nextval('sq'), which draws from a.sq in a session on a.
// Printed under the path of that session, nextval('public.sq') is nextval('sq')
// where this database has no a.sq and the other one has. A session behind a
// pooling proxy can look in other schemas than like says, too, so no short text
// is safe.
//
// The search path is set for one transaction, which is rolled back, so a
// session of a pooling proxy keeps no setting. A connection whose engine
// resolves no names along a path, one a provider serves, and one whose session
// holds a transaction already are refused with [ErrNamesNotMoved].
func (dc *DatabaseConnection) ReadSchemaNamedAs(
	ctx context.Context, like catalog.ServerInfo, schemas []string,
) (*catalog.Database, catalog.ServerInfo, error) {
	if dc == nil {
		return nil, catalog.ServerInfo{}, fmt.Errorf("%w: there is no connection", ErrNamesNotMoved)
	}
	info, _, err := dc.namesOf(like)
	if err != nil {
		return nil, catalog.ServerInfo{}, fmt.Errorf("%w: %w", ErrNamesNotMoved, err)
	}
	// Whether a read reports the schema of every object is decided by the URL,
	// and this one reports what a read over like does.
	info.URL = like.URL
	newReader, _ := dc.factoriesFor(info)
	var read *catalog.Database
	ran, err := dc.WithRolledBackTransaction(ctx, "read the schema with every name qualified", func(ctx context.Context, tx *sql.Tx) error {
		// pg_catalog is searched whatever the path says, and no user schema is.
		if _, err := tx.ExecContext(ctx, "SET LOCAL search_path TO pg_catalog"); err != nil {
			return fmt.Errorf("set the transaction's search_path: %w", err)
		}
		reader := newReader(sqlrunner.NewTx(tx))
		if scoped, ok := reader.(schemaScopedReader); ok {
			scoped.SetSchemas(schemas)
		}
		var err error
		read, err = reader.ReadSchemaContext(ctx)
		return err
	})
	if err != nil {
		return nil, catalog.ServerInfo{}, err
	}
	if !ran {
		return nil, catalog.ServerInfo{}, fmt.Errorf("%w: no transaction of its own could be opened", ErrNamesNotMoved)
	}
	return dc.engine().MarkRead(read, info), info, nil
}
