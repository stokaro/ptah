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
	for _, schemaName := range r.catalogScopes() {
		if err := r.readUnmodeledInSchema(ctx, database, schemaName); err != nil {
			return err
		}
	}
	return r.readUnmodeledInDatabase(ctx, database)
}

// readUnmodeledInSchema lists objects and attributes outside the model.
// Read version-specific catalog columns through to_jsonb so older servers
// can plan the query. A missing attribute produces SQL NULL.
//
// A read leaves out the NO INHERIT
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
			SELECT 'rewrite rule', c.relname || '.' || r.rulename, c.relname, c.relnamespace
			FROM pg_catalog.pg_rewrite r
			JOIN pg_catalog.pg_class c ON c.oid = r.ev_class
			WHERE r.rulename <> '_RETURN'
			UNION ALL
			SELECT 'extended statistics', s.stxname, c.relname, s.stxnamespace
			FROM pg_catalog.pg_statistic_ext s JOIN pg_catalog.pg_class c ON c.oid = s.stxrelid
			UNION ALL
			SELECT 'text search configuration', cfgname, '', cfgnamespace FROM pg_catalog.pg_ts_config
			UNION ALL
			SELECT 'text search dictionary', dictname, '', dictnamespace FROM pg_catalog.pg_ts_dict
			UNION ALL
			SELECT 'text search parser', prsname, '', prsnamespace FROM pg_catalog.pg_ts_parser
			UNION ALL
			SELECT 'text search template', tmplname, '', tmplnamespace FROM pg_catalog.pg_ts_template
			UNION ALL
			SELECT 'conversion', conname, '', connamespace FROM pg_catalog.pg_conversion
			UNION ALL
			SELECT a.kind, p.proname || '(' || pg_get_function_identity_arguments(p.oid) || ')', '', p.pronamespace
			FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_language l ON l.oid = p.prolang
			CROSS JOIN LATERAL (VALUES
			    ('window function', p.prokind = 'w'),
			    ('internal function', l.lanname = 'internal' AND p.prokind = 'f'),
			    ('function COST', p.prokind = 'f' AND p.procost <> CASE WHEN l.lanname IN ('internal','c') THEN 1 ELSE 100 END),
			    ('function ROWS', p.prokind = 'f' AND p.proretset AND p.prorows <> 1000)
			) a(kind, present)
			WHERE a.present AND NOT EXISTS (
			    SELECT 1 FROM pg_catalog.pg_depend d
			    WHERE d.classid = 'pg_catalog.pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e'
			)
			UNION ALL
			SELECT a.kind, c.relname, CASE WHEN c.relkind IN ('r','p') THEN c.relname ELSE '' END, c.relnamespace
			FROM pg_catalog.pg_class c
			CROSS JOIN LATERAL (VALUES
			    ('table inheritance', NOT c.relispartition AND EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid)),
			    ('typed table', c.reloftype <> 0),
			    ('replica identity', c.relreplident <> 'd' AND c.relkind IN ('r','p')),
			    ('unlogged sequence', c.relkind='S' AND c.relpersistence='u')
			) a(kind, present)
			WHERE c.relkind IN ('r','p','S') AND a.present
			UNION ALL
			SELECT 'storage parameter ' || split_part(opt, '=', 1), c.relname, c.relname, c.relnamespace
			FROM pg_catalog.pg_class c CROSS JOIN LATERAL unnest(c.reloptions) opt
			WHERE c.relkind IN ('r','p')
			UNION ALL
			SELECT x.kind, c.relname || '.' || a.attname,
			       CASE WHEN c.relkind IN ('r','p') THEN c.relname ELSE '' END, c.relnamespace
			FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
			JOIN pg_catalog.pg_type t ON t.oid=a.atttypid
			CROSS JOIN LATERAL (VALUES
			    ('column STORAGE', c.relkind IN ('r','p') AND a.attstorage<>t.typstorage),
			    ('column COMPRESSION', c.relkind IN ('r','p') AND to_jsonb(a)->>'attcompression' IN ('p','l')),
			    ('column STATISTICS', c.relkind IN ('r','p') AND a.attstattarget>=0),
			    ('view column default', c.relkind='v' AND a.atthasdef),
			    ('view column comment', c.relkind='v' AND col_description(c.oid,a.attnum) IS NOT NULL),
			    ('composite attribute collation', c.relkind='c' AND a.attcollation<>t.typcollation)
			) x(kind, present)
			WHERE c.relkind IN ('r','p','v','c') AND x.present
			UNION ALL
			SELECT 'primary key comment', c.relname || '.' || k.conname, c.relname, c.relnamespace
			FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class c ON c.oid=k.conrelid
			WHERE k.contype='p' AND obj_description(k.oid,'pg_constraint') IS NOT NULL
			UNION ALL
			SELECT 'custom multirange name', t.typname || '.' || m.typname, '', t.typnamespace
			FROM pg_catalog.pg_range r
			JOIN pg_catalog.pg_type t ON t.oid=r.rngtypid
			JOIN pg_catalog.pg_type m ON m.oid=(to_jsonb(r)->>'rngmultitypid')::oid
			WHERE m.typname<>CASE WHEN strpos(t.typname,'range')>0
			    THEN regexp_replace(t.typname,'range','multirange') ELSE t.typname || '_multirange' END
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
	rows, err := r.catalogQuery(ctx, query, schemaName)
	if err != nil {
		return fmt.Errorf("read unmodeled PostgreSQL objects in schema %q: %w", schemaName, err)
	}
	defer rows.Close()
	for rows.Next() {
		object := catalog.UnmodeledObject{Reason: "Ptah does not compare this object kind"}
		if err := rows.Scan(&object.Kind, &object.Name, &object.Table); err != nil {
			return fmt.Errorf("read unmodeled PostgreSQL objects in schema %q: %w", schemaName, err)
		}
		object.Schema = r.outputSchema(rows.schema)
		switch object.Kind {
		case "function COST", "function ROWS":
			object.Reason = "replacing this function resets this setting to the PostgreSQL default"
		case noInheritClause:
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
