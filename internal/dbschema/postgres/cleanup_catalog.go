package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/dbreset"
	"ptah.run/internal/pgdefaultacl"
	"ptah.run/internal/sqlident"
)

// CleanupCatalog returns what PostgreSQL's catalog answers a cleanup plan:
// the runtime objects the schema reader does not describe, the depth of each
// view and the relation locks of a scoped plan. It is nil on a dialect whose
// descriptor does not state that the cleanup was measured against its
// catalog (descriptor.Cleanup.CatalogInventory): CockroachDB, YugabyteDB and
// Spanner answer the PostgreSQL wire protocol through the same writer, and
// the inventory was measured on PostgreSQL alone.
func (w *PostgreSQLWriter) CleanupCatalog() dbreset.CleanupCatalog {
	if described, _ := platform.Lookup(w.dialect); !described.Cleanup.CatalogInventory {
		return nil
	}
	return postgresCleanupCatalog{}
}

// postgresCleanupCatalog reads PostgreSQL's catalog for a cleanup plan.
type postgresCleanupCatalog struct{}

// Objects lists the sequences, foreign tables, routines, operators,
// operator classes, operator families and
// collations of schema, which the writer's cleanup
// drops and the schema reader does not describe, and the default privileges
// the cleanup revokes. A blank schema is public, and any other keeps its
// bytes.
//
// An object an extension owns is left out: it goes with its extension, and
// the server refuses to drop it alone. Measured on PostgreSQL 18.7 with citext
// and pg_trgm in public, listing them made a plan of 49 changes, 46 of them
// drops of the extensions' operators, operator classes and families, and
// citext's min and max aggregates, which the apply then refused.
func (postgresCleanupCatalog) Objects(ctx context.Context, q dbreset.Querier, schema string) ([]dbreset.CleanupObject, error) {
	if strings.TrimSpace(schema) == "" {
		schema = "public"
	}
	rows, err := q.QueryContext(ctx, `
		WITH managed_namespaces AS (SELECT oid,nspname FROM pg_catalog.pg_namespace WHERE nspname=$1),
        sequence_objects AS (
			SELECT
				c.oid,
				n.nspname,
				c.relname,
				owner_tbl.relname AS owner_table,
				CASE
					WHEN dep.refobjid IS NULL THEN false
					WHEN dep.deptype = 'i' THEN true
					WHEN owner_col_type.typtype = 'd' THEN false
					ELSE EXISTS (
						SELECT 1
						FROM pg_attrdef ad
						JOIN pg_depend dd ON dd.classid = 'pg_attrdef'::regclass
							AND dd.objid = ad.oid
							AND dd.refclassid = 'pg_class'::regclass
							AND dd.refobjid = c.oid
							AND dd.deptype = 'n'
						WHERE ad.adrelid = dep.refobjid AND ad.adnum = dep.refobjsubid
					)
				END AS is_implicit
			FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			LEFT JOIN pg_depend dep ON dep.objid = c.oid
				AND dep.classid = 'pg_class'::regclass
				AND dep.refclassid = 'pg_class'::regclass
				AND dep.deptype IN ('a', 'i')
				AND dep.refobjsubid > 0
			LEFT JOIN pg_class owner_tbl ON owner_tbl.oid = dep.refobjid
			LEFT JOIN pg_attribute owner_col ON owner_col.attrelid = dep.refobjid
				AND owner_col.attnum = dep.refobjsubid
			LEFT JOIN pg_type owner_col_type ON owner_col_type.oid = owner_col.atttypid
			WHERE n.nspname = $1 AND c.relkind = 'S'`+notExtensionMember("pg_class", "c.oid")+`
		),
		runtime_objects AS (
			SELECT
				'sequence'::text AS object_kind,
				nspname AS object_schema,
				relname AS object_name,
				relname AS selector_name,
				is_implicit,
				COALESCE(owner_table, '') AS owner_table,
				format('DROP SEQUENCE IF EXISTS %I.%I RESTRICT', nspname, relname) AS drop_statement
			FROM sequence_objects

			UNION ALL

			SELECT
				'foreign_table',
				n.nspname,
				c.relname,
				c.relname,
				false,
				'',
				format('DROP FOREIGN TABLE IF EXISTS %I.%I RESTRICT', n.nspname, c.relname)
			FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = $1 AND c.relkind = 'f'`+notExtensionMember("pg_class", "c.oid")+`

			UNION ALL

			SELECT
				CASE p.prokind
					WHEN 'p' THEN 'procedure'
					WHEN 'a' THEN 'aggregate'
					ELSE 'function'
				END,
				n.nspname,
				format('%s(%s)', p.proname, `+cleanupRoutineArguments+`),
				p.proname,
				false,
				'',
				format(
					'DROP %s IF EXISTS %I.%I(%s) RESTRICT',
					CASE p.prokind
						WHEN 'p' THEN 'PROCEDURE'
						WHEN 'a' THEN 'AGGREGATE'
						ELSE 'FUNCTION'
					END,
					n.nspname,
					p.proname,
					`+cleanupRoutineArguments+`
				)
			FROM pg_proc p
			JOIN pg_namespace n ON n.oid = p.pronamespace
			JOIN pg_language l ON l.oid = p.prolang
			WHERE n.nspname = $1
			  AND (p.prokind IN ('p', 'a', 'w') OR
			       (p.prokind = 'f' AND NOT (TRUE `+describedRoutinePredicate+`)))
			  AND NOT EXISTS (
				SELECT 1
				FROM pg_depend d
				WHERE d.classid = 'pg_proc'::regclass
				  AND d.objid = p.oid
				  AND d.deptype = 'i'
			  )`+notExtensionMember("pg_proc", "p.oid")+`

			UNION ALL

			SELECT
				'operator_class',
				n.nspname,
				format('%s USING %s', opc.opcname, am.amname),
				opc.opcname,
				false,
				'',
				format('DROP OPERATOR CLASS IF EXISTS %I.%I USING %I RESTRICT', n.nspname, opc.opcname, am.amname)
			FROM pg_opclass opc
			JOIN pg_am am ON am.oid = opc.opcmethod
			JOIN pg_namespace n ON n.oid = opc.opcnamespace
			WHERE n.nspname = $1`+notExtensionMember("pg_opclass", "opc.oid")+`

			UNION ALL

			SELECT
				'operator_family',
				n.nspname,
				format('%s USING %s', opf.opfname, am.amname),
				opf.opfname,
				false,
				'',
				format('DROP OPERATOR FAMILY IF EXISTS %I.%I USING %I RESTRICT', n.nspname, opf.opfname, am.amname)
			FROM pg_opfamily opf
			JOIN pg_am am ON am.oid = opf.opfmethod
			JOIN pg_namespace n ON n.oid = opf.opfnamespace
			WHERE n.nspname = $1`+notExtensionMember("pg_opfamily", "opf.oid")+`

			UNION ALL

			SELECT
				'operator',
				n.nspname,
				format('%s(%s, %s)', o.oprname, operator_args.leftarg, operator_args.rightarg),
				o.oprname,
				false,
				'',
				format('DROP OPERATOR IF EXISTS %I.%s(%s, %s) RESTRICT',
					n.nspname, o.oprname, operator_args.leftarg, operator_args.rightarg)
			FROM pg_operator o
			JOIN pg_namespace n ON n.oid = o.oprnamespace
			CROSS JOIN LATERAL (
				SELECT
					CASE WHEN o.oprleft = 0 THEN 'NONE' ELSE format_type(o.oprleft, NULL) END AS leftarg,
					CASE WHEN o.oprright = 0 THEN 'NONE' ELSE format_type(o.oprright, NULL) END AS rightarg
			) operator_args
			WHERE n.nspname = $1`+notExtensionMember("pg_operator", "o.oid")+`

			UNION ALL

			SELECT
				'collation',
				n.nspname,
				c.collname,
				c.collname,
				false,
				'',
				format('DROP COLLATION IF EXISTS %I.%I RESTRICT', n.nspname, c.collname)
			FROM pg_collation c
			JOIN pg_namespace n ON n.oid = c.collnamespace
			WHERE n.nspname = $1`+notExtensionMember("pg_collation", "c.oid")+`
            UNION ALL
            SELECT kind,nspname,name,name,false,'',statement FROM (`+extraCleanupObjects+`) extra
		)
		SELECT object_kind, object_schema, object_name, selector_name, is_implicit, owner_table, drop_statement
		FROM runtime_objects
		ORDER BY object_kind, object_name`, schema)
	if err != nil {
		return nil, fmt.Errorf("inspect PostgreSQL runtime objects: %w", err)
	}
	defer rows.Close()

	objects := make([]dbreset.CleanupObject, 0)
	for rows.Next() {
		var kind string
		var schema string
		var name string
		var selectorName string
		var implicit bool
		var table sql.NullString
		var command string
		if err := rows.Scan(&kind, &schema, &name, &selectorName, &implicit, &table, &command); err != nil {
			return nil, fmt.Errorf("scan PostgreSQL runtime object: %w", err)
		}
		objectKind, ok := cleanupObjectKind(kind)
		if !ok {
			return nil, fmt.Errorf("inspect PostgreSQL runtime objects: unsupported object kind %q", kind)
		}
		objects = append(objects, dbreset.CleanupObject{
			Kind:         objectKind,
			Schema:       schema,
			Table:        table.String,
			Name:         name,
			SelectorName: selectorName,
			Implicit:     implicit,
			Statement:    command,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate PostgreSQL runtime objects: %w", err)
	}
	revokes, err := cleanupDefaultPrivileges(ctx, q, schema)
	if err != nil {
		return nil, err
	}
	return append(objects, revokes...), nil
}

// notExtensionMember is the condition that leaves out an object of
// catalogTable, whose oid is oid, that an extension owns.
func notExtensionMember(catalogTable, oid string) string {
	return `
			  AND NOT EXISTS (
				SELECT 1
				FROM pg_depend member
				WHERE member.classid = '` + catalogTable + `'::regclass
				  AND member.objid = ` + oid + `
				  AND member.deptype = 'e'
			  )`
}

// cleanupObjectKinds are the kinds the runtime query reports, each the plan's
// own name for it.
var cleanupObjectKinds = []string{
	"aggregate", "collation", "default_privilege", "foreign_table", "function", "operator", "operator_class",
	"operator_family", "procedure", "sequence",
	"cast", "conversion", "text_search_configuration", "text_search_dictionary", "text_search_parser", "text_search_template",
}

// cleanupObjectKind folds a kind the runtime query reports onto the plan's
// name for it, and reports false for one the plan has no name for.
func cleanupObjectKind(kind string) (string, bool) {
	kind = strings.ToLower(strings.TrimSpace(kind))
	return kind, slices.Contains(cleanupObjectKinds, kind)
}

// cleanupDefaultPrivileges names each default privilege the cleanup revokes,
// one object per grantee, with the statement the writer's cleanup runs for
// it.
//
// Both read through [pgdefaultacl.ReadRevokes], so the plan prints the revoke
// DropAllTables executes and a narrowed plan executes the same statement. A
// read of its own spelled the revoke differently and exploded the ACL with
// aclexplode, which answers nothing on CockroachDB v25.4 (stokaro/ptah#3832).
func cleanupDefaultPrivileges(ctx context.Context, q dbreset.Querier, schema string) ([]dbreset.CleanupObject, error) {
	revokes, err := pgdefaultacl.ReadRevokes(ctx, q, []string{schema})
	if err != nil {
		return nil, fmt.Errorf("inspect PostgreSQL default privileges: %w", err)
	}
	objects := make([]dbreset.CleanupObject, 0, len(revokes))
	for _, revoke := range revokes {
		objects = append(objects, dbreset.CleanupObject{
			Kind:         "default_privilege",
			Schema:       revoke.Schema,
			Name:         revoke.Name(),
			SelectorName: revoke.GrantorName() + ":" + revoke.Class + ":" + revoke.GranteeName(),
			Statement:    revoke.Statement,
		})
	}
	return objects, nil
}

// ViewDepths answers, for each view and materialized view of schema, the
// longest chain of views of the schema it reads through, through pg_rewrite
// and pg_depend, and an empty list, not nil, for a schema with no view: the
// engine orders views. A blank schema is public, and any other keeps its
// bytes.
func (postgresCleanupCatalog) ViewDepths(ctx context.Context, q dbreset.Querier, schema string) ([]dbreset.ViewDepth, error) {
	if strings.TrimSpace(schema) == "" {
		schema = "public"
	}
	rows, err := q.QueryContext(ctx, `
		WITH RECURSIVE
		managed_views AS (
			SELECT c.oid, c.relnamespace, c.relname, c.relkind
			FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = $1 AND c.relkind IN ('v', 'm')
		),
		view_dependencies AS (
			`+realViewDependencies+`
		),
		view_depths AS (
			SELECT view.oid, 0 AS depth
			FROM managed_views view
			WHERE NOT EXISTS (
				SELECT 1
				FROM view_dependencies dependency
				WHERE dependency.dependent_oid = view.oid
			)

			`+viewDepthRecursion+`
		)
		SELECT
			view.relname,
			view.relkind,
			COALESCE(MAX(depth.depth), 0)
		FROM managed_views view
		LEFT JOIN view_depths depth ON depth.oid = view.oid
		GROUP BY view.oid, view.relname, view.relkind
		ORDER BY view.relname
	`, schema)
	if err != nil {
		return nil, fmt.Errorf("inspect PostgreSQL view dependencies before cleanup: %w", err)
	}
	defer rows.Close()

	depths := make([]dbreset.ViewDepth, 0)
	for rows.Next() {
		var name string
		var relkind string
		var depth int
		if err := rows.Scan(&name, &relkind, &depth); err != nil {
			return nil, fmt.Errorf("scan PostgreSQL view dependency: %w", err)
		}
		kind := "view"
		if relkind == "m" {
			kind = "materialized_view"
		}
		depths = append(depths, dbreset.ViewDepth{Kind: kind, Name: name, Depth: depth})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate PostgreSQL view dependencies: %w", err)
	}
	return depths, nil
}

// LockRelations locks every relation a scoped plan drops in ACCESS EXCLUSIVE
// mode, in one statement and in name order, so a concurrent session cannot
// add a dependent between the check and the drops.
func (postgresCleanupCatalog) LockRelations(ctx context.Context, executor dbreset.Executor, relations []dbreset.Relation) error {
	qualified := make([]string, 0, len(relations))
	for _, relation := range relations {
		name := sqlident.Qualified(platform.Postgres, relation.Schema, relation.Name)
		if !slices.Contains(qualified, name) {
			qualified = append(qualified, name)
		}
	}
	if len(qualified) == 0 {
		return nil
	}
	slices.Sort(qualified)
	statement := "LOCK TABLE " + strings.Join(qualified, ", ") + " IN ACCESS EXCLUSIVE MODE"
	if err := executor.ExecuteSQL(ctx, statement); err != nil {
		return fmt.Errorf("lock planned schema cleanup relations: %w", err)
	}
	return nil
}

// extraCleanupObjects is shared by the preview and the writer. PostgreSQL
// casts have no namespace. A cast belongs here only if cleanup owns one
// of its types or the function that implements it. An extension owns its
// members, so cleanup must not issue individual drops for them. An
// internal cast, such as a range to its multirange, goes with its type.
const extraCleanupObjects = `
    SELECT 34 AS priority, 'cast' AS kind, owner.nspname, cast_name AS name,
           'DROP CAST IF EXISTS ' || cast_name || ' RESTRICT' AS statement
    FROM pg_catalog.pg_cast k
    JOIN pg_catalog.pg_type src ON src.oid=k.castsource
    JOIN pg_catalog.pg_type dst ON dst.oid=k.casttarget
    JOIN pg_catalog.pg_namespace sn ON sn.oid=src.typnamespace
    JOIN pg_catalog.pg_namespace dn ON dn.oid=dst.typnamespace
    LEFT JOIN pg_catalog.pg_proc f ON f.oid=k.castfunc
    CROSS JOIN LATERAL (
        SELECT nspname FROM managed_namespaces
        WHERE oid IN (src.typnamespace,dst.typnamespace,f.pronamespace)
        ORDER BY nspname LIMIT 1
    ) owner
    CROSS JOIN LATERAL (
        SELECT format('(%I.%I AS %I.%I)',sn.nspname,src.typname,dn.nspname,dst.typname) AS cast_name
    ) target
    WHERE NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_depend d
        WHERE d.classid='pg_catalog.pg_cast'::regclass AND d.objid=k.oid AND d.deptype IN ('e','i')
    )
    UNION ALL
    SELECT x.priority,x.kind,n.nspname,x.name,
           format('DROP %s IF EXISTS %I.%I RESTRICT',x.verb,n.nspname,x.name)
    FROM (
        SELECT 31 AS priority, 'text_search_configuration' AS kind,'TEXT SEARCH CONFIGURATION' AS verb,
               cfgname AS name,cfgnamespace AS namespace,'pg_catalog.pg_ts_config'::regclass AS classid,oid
        FROM pg_catalog.pg_ts_config
        UNION ALL
        SELECT 32,'text_search_dictionary','TEXT SEARCH DICTIONARY',dictname,dictnamespace,'pg_catalog.pg_ts_dict'::regclass,oid
        FROM pg_catalog.pg_ts_dict
        UNION ALL
        SELECT 33,'text_search_parser','TEXT SEARCH PARSER',prsname,prsnamespace,'pg_catalog.pg_ts_parser'::regclass,oid
        FROM pg_catalog.pg_ts_parser
        UNION ALL
        SELECT 33,'text_search_template','TEXT SEARCH TEMPLATE',tmplname,tmplnamespace,'pg_catalog.pg_ts_template'::regclass,oid
        FROM pg_catalog.pg_ts_template
        UNION ALL
        SELECT 34,'conversion','CONVERSION',conname,connamespace,'pg_catalog.pg_conversion'::regclass,oid
        FROM pg_catalog.pg_conversion
    ) x
    JOIN managed_namespaces n ON n.oid=x.namespace
    WHERE NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid=x.classid AND d.objid=x.oid AND d.deptype='e'
    )`
