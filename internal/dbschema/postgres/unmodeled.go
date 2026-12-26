package postgres

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
)

// noInheritClause is the kind a constraint's NO INHERIT is recorded under.
const noInheritClause = "NO INHERIT clause"

// readUnmodeledObjects names PostgreSQL objects the schema comparison cannot
// describe. This reader also serves other PostgreSQL-wire engines; their
// catalogs do not promise these tables or columns, so they take no such query.
func (r *Reader) readUnmodeledObjects(ctx context.Context, database *catalog.Database) error {
	if r.dialect != platform.Postgres {
		return nil
	}
	for _, schemaName := range r.schemasToRead() {
		if err := r.readUnmodeledInSchema(ctx, database, schemaName); err != nil {
			return err
		}
	}
	return r.readUnmodeledInDatabase(ctx, database)
}

// readUnmodeledInSchema names the objects of one schema, and the NO INHERIT
// clause of a constraint, which a read describes as if it were not there: a
// table that inherits from the constraint's table accepts a row the described
// constraint refuses. A table an extension owns is not described, so its
// constraints are not named.
func (r *Reader) readUnmodeledInSchema(ctx context.Context, database *catalog.Database, schemaName string) error {
	const query = `
		SELECT kind, name, table_name FROM (
			SELECT 'aggregate' AS kind,
			       p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')' AS name,
			       '' AS table_name,
			       p.pronamespace AS namespace
			FROM pg_catalog.pg_proc p WHERE p.prokind = 'a'
			UNION ALL
			SELECT 'collation', c.collname, '', c.collnamespace
			FROM pg_catalog.pg_collation c
			UNION ALL
			SELECT 'foreign table', c.relname, '', c.relnamespace
			FROM pg_catalog.pg_class c WHERE c.relkind = 'f'
			UNION ALL
			SELECT '` + noInheritClause + `', c.relname || '.' || k.conname, c.relname, c.relnamespace
			FROM pg_catalog.pg_constraint k
			JOIN pg_catalog.pg_class c ON c.oid = k.conrelid
			WHERE k.connoinherit AND k.contype IN ('c', 'n')
			  AND NOT EXISTS (
				SELECT 1 FROM pg_catalog.pg_depend d
				WHERE d.classid = 'pg_catalog.pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e'
			  )
		) objects
		JOIN pg_catalog.pg_namespace n ON n.oid = objects.namespace
		WHERE n.nspname = $1
		ORDER BY kind, name`
	rows, err := r.db.QueryContext(ctx, query, schemaName)
	if err != nil {
		return fmt.Errorf("read unmodeled PostgreSQL objects in schema %q: %w", schemaName, err)
	}
	defer rows.Close()
	for rows.Next() {
		object := catalog.UnmodeledObject{Schema: r.outputSchema(schemaName), Reason: "Ptah does not compare this object kind"}
		if err := rows.Scan(&object.Kind, &object.Name, &object.Table); err != nil {
			return fmt.Errorf("read unmodeled PostgreSQL objects in schema %q: %w", schemaName, err)
		}
		if object.Kind == noInheritClause {
			object.Reason = "the constraint is described without it, so a table that inherits from this one would get the constraint too"
		}
		database.UnmodeledObjects = append(database.UnmodeledObjects, object)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read unmodeled PostgreSQL objects in schema %q: %w", schemaName, err)
	}
	return nil
}

func (r *Reader) readUnmodeledInDatabase(ctx context.Context, database *catalog.Database) error {
	const query = `
		SELECT 'event trigger' AS kind, evtname AS name FROM pg_catalog.pg_event_trigger
		ORDER BY kind, name`
	rows, err := r.db.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("read unmodeled PostgreSQL database objects: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		object := catalog.UnmodeledObject{Reason: "Ptah does not compare this object kind"}
		if err := rows.Scan(&object.Kind, &object.Name); err != nil {
			return fmt.Errorf("read unmodeled PostgreSQL database objects: %w", err)
		}
		database.UnmodeledObjects = append(database.UnmodeledObjects, object)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read unmodeled PostgreSQL database objects: %w", err)
	}
	return nil
}
