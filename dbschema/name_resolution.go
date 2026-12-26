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
	info := dc.info
	info.Schema = schema
	info.IdentifierSemantics = dc.info.IdentifierSemantics.Clone()
	info.IdentifierSemantics.DefaultSchema = schema
	info.IdentifierSemantics.SearchPath = path
	return info, quotedPath(dc.info.Dialect, path), nil
}

// quotedPath is path as a SET statement writes it.
func quotedPath(dialect string, path []string) string {
	quoted := make([]string, 0, len(path))
	for _, name := range path {
		quoted = append(quoted, sqlident.Ident(dialect, name))
	}
	return strings.Join(quoted, ", ")
}

// ErrNamesNotMoved is the error of [DatabaseConnection.ReadSchemaNamedAs] on a
// connection whose names the read cannot resolve as another session does.
var ErrNamesNotMoved = errors.New("the connection cannot read its names as another session resolves them")

// ReadSchemaNamedAs reads schemas, as [ReadSchemaWithSchemasContext] does, on a
// session that resolves unqualified names as the session like describes, and
// returns the read with what it says of the server, whose URL, schema and
// search path are those of like. The search path of like is the one its session
// searches. Behind a pooling proxy that can be another one than its URL asks for.
//
// It is for the read of one database that is compared with a read of another,
// where the plan runs on that other one. A server that resolves names along a
// search path prints a name without its schema when the path finds it, in a
// default, a CHECK, a view body, a routine signature and a column type. Read
// under two paths, two equal defaults differ, and the text of one names
// another object under the path of the other: `nextval('b.sq')` printed under
// `b` is `nextval('sq')`, which under `a` draws from a.sq. The read names the
// schema of each object where a read over like does too: a URL that pins no
// schema names every one.
//
// The search path is set for one transaction, which is rolled back, so a
// session of a pooling proxy keeps no setting. A schema the path names and the
// database does not hold resolves nothing. A connection whose engine resolves
// no names along a path, one a provider serves, and one whose session holds a
// transaction already are refused with [ErrNamesNotMoved].
func (dc *DatabaseConnection) ReadSchemaNamedAs(
	ctx context.Context, like catalog.ServerInfo, schemas []string,
) (*catalog.Database, catalog.ServerInfo, error) {
	if dc == nil {
		return nil, catalog.ServerInfo{}, fmt.Errorf("%w: there is no connection", ErrNamesNotMoved)
	}
	info, path, err := dc.namesOf(like)
	if err != nil {
		return nil, catalog.ServerInfo{}, fmt.Errorf("%w: %w", ErrNamesNotMoved, err)
	}
	if searched := like.IdentifierSemantics.SearchPath; len(searched) > 0 {
		path = quotedPath(dc.info.Dialect, searched)
	}
	// Whether a read names every schema is decided by the URL, and this one is
	// named as a read over like is.
	info.URL = like.URL
	newReader, _ := dc.factoriesFor(info)
	var read *catalog.Database
	ran, err := dc.WithRolledBackTransaction(ctx, "read the schema under another search path", func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "SET LOCAL search_path TO "+path); err != nil {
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
