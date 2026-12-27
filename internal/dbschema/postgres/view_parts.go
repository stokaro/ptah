package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// readHeldState reads what a DROP of a view, a materialized view or a routine
// takes and a CREATE from a declaration does not bring back, beside the
// privileges and the owners of relations that [Reader.readRoleManagedObjects]
// reads: [catalog.Database.ViewParts] and [catalog.Function.Owner].
//
// The indexes and triggers are the ones the description holds, taken before
// any selection narrows it, with the statement the server prints for each.
func (r *Reader) readHeldState(ctx context.Context, schema *catalog.Database) error {
	if !r.caps.Has(capability.PostgresCatalogFunctions) {
		return nil
	}
	if err := r.readRoutineOwners(ctx, schema); err != nil {
		return err
	}
	return r.readViewParts(ctx, schema)
}

// readRoutineOwners records the role that owns each routine of schema, and
// whether this connection could give the routine back to it. The server checks
// what [PostgreSQLWriter.OwnerTransfers] says of a view. A server that does not
// report an owner, as CockroachDB does not for every routine, leaves it empty.
func (r *Reader) readRoutineOwners(ctx context.Context, schema *catalog.Database) error {
	if len(schema.Functions) == 0 {
		return nil
	}
	const query = `
		SELECT p.proname, pg_get_function_identity_arguments(p.oid), owner.rolname,
		       NOT ($3 AND ` + holdsYugabyteAdmin + ` OR pg_has_role(current_user, owner.oid,
		                CASE WHEN $2 AND current_setting('server_version_num')::integer >= 160000 THEN 'SET' ELSE 'MEMBER' END)
		            AND ($2 AND connected.rolsuper OR has_schema_privilege(owner.rolname::text, n.oid, 'CREATE')))
		FROM pg_proc p
		JOIN pg_namespace n ON n.oid = p.pronamespace
		JOIN pg_roles owner ON owner.oid = p.proowner
		JOIN pg_roles connected ON connected.rolname = current_user
		WHERE n.nspname = $1`
	type routine struct{ schema, name, arguments string }
	type held struct {
		owner    string
		withheld bool
	}
	owners := make(map[routine]held, len(schema.Functions))
	for _, schemaName := range r.schemasToRead() {
		if err := r.eachRow(ctx, query, schemaName, func(rows *sql.Rows) error {
			found := routine{schema: r.outputSchema(schemaName)}
			var owner held
			if err := rows.Scan(&found.name, &found.arguments, &owner.owner, &owner.withheld); err != nil {
				return err
			}
			owners[found] = owner
			return nil
		}, r.dialect == platform.Postgres || r.dialect == platform.YugabyteDB, r.dialect == platform.YugabyteDB); err != nil {
			return fmt.Errorf("read routine owners in schema %q: %w", schemaName, err)
		}
	}
	for i := range schema.Functions {
		function := &schema.Functions[i]
		if function.IdentityArguments != nil {
			owner := owners[routine{schema: function.Schema, name: function.Name, arguments: *function.IdentityArguments}]
			function.Owner, function.OwnerWithheld = owner.owner, owner.withheld
		}
	}
	return nil
}

// viewID names a view or a materialized view of the read. The two kinds
// share one namespace, so the name alone tells them apart.
type viewID struct{ schema, name string }

// readViewParts fills schema.ViewParts with one entry per view and
// materialized view that has any part.
func (r *Reader) readViewParts(ctx context.Context, schema *catalog.Database) error {
	parts := make([]catalog.ViewParts, 0, len(schema.Views)+len(schema.MatViews))
	for _, view := range schema.Views {
		parts = append(parts, catalog.ViewParts{Schema: view.Schema, Name: view.Name})
	}
	for _, view := range schema.MatViews {
		parts = append(parts, catalog.ViewParts{Schema: view.Schema, Name: view.Name, Materialized: true})
	}
	if len(parts) == 0 {
		return nil
	}
	of := make(map[viewID]*catalog.ViewParts, len(parts))
	for i := range parts {
		of[viewID{schema: parts[i].Schema, name: parts[i].Name}] = &parts[i]
	}
	for _, index := range schema.Indexes {
		if view := of[viewID{schema: index.Schema, name: index.TableName}]; view != nil {
			view.Attached = append(view.Attached, catalog.ViewAttachment{
				Kind: catalog.ViewIndex, Schema: index.Schema, Name: index.Name, Columns: indexKeyColumns(index),
				Statement: index.Definition, Comment: index.Comment,
			})
		}
	}
	for _, trigger := range schema.Triggers {
		if view := of[viewID{schema: trigger.Schema, name: trigger.Table}]; view != nil {
			view.Attached = append(view.Attached, catalog.ViewAttachment{
				Kind: catalog.ViewTrigger, Schema: trigger.Schema, Name: trigger.Name, Statement: trigger.Definition, Comment: trigger.Comment,
			})
		}
	}
	for _, schemaName := range r.schemasToRead() {
		if err := r.readViewColumns(ctx, schemaName, of); err != nil {
			return err
		}
		if err := r.readViewRulesAndStatistics(ctx, schemaName, of); err != nil {
			return err
		}
		if err := r.readViewPartDependencies(ctx, schemaName, of); err != nil {
			return err
		}
	}
	for _, view := range parts {
		if len(view.Columns) > 0 || len(view.Attached) > 0 {
			schema.ViewParts = append(schema.ViewParts, view)
		}
	}
	return nil
}

// indexKeyColumns lists the plain columns of an index's key.
func indexKeyColumns(index catalog.Index) []string {
	var columns []string
	for _, part := range index.Parts {
		if part.Expr == "" {
			columns = append(columns, part.Name)
		}
	}
	return columns
}

// readViewColumns adds the columns of the views in schemaName that have a
// default or a comment of their own.
func (r *Reader) readViewColumns(ctx context.Context, schemaName string, of map[viewID]*catalog.ViewParts) error {
	const query = `
		SELECT c.relname, a.attname,
		       format_type(a.atttypid, a.atttypmod) AS column_type,
		       COALESCE(pg_get_expr(d.adbin, d.adrelid), '') AS default_expression,
		       COALESCE(col_description(c.oid, a.attnum::integer), '') AS comment
		FROM pg_attribute a
		JOIN pg_class c ON c.oid = a.attrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		WHERE n.nspname = $1
		  AND c.relkind IN ('v', 'm')
		  AND a.attnum > 0
		  AND NOT a.attisdropped
		  AND (d.adbin IS NOT NULL OR col_description(c.oid, a.attnum::integer) IS NOT NULL)
		ORDER BY c.relname, a.attnum`
	if err := r.eachRow(ctx, query, schemaName, func(rows *sql.Rows) error {
		var name string
		var column catalog.ViewColumn
		if err := rows.Scan(&name, &column.Name, &column.Type, &column.Default, &column.Comment); err != nil {
			return err
		}
		if view := of[viewID{schema: r.outputSchema(schemaName), name: name}]; view != nil {
			view.Columns = append(view.Columns, column)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("read view columns in schema %q: %w", schemaName, err)
	}
	return nil
}

// readViewRulesAndStatistics adds the rules of the views in schemaName other
// than the one that is the view's own query, and the extended statistics on
// its materialized views. Only PostgreSQL is asked: the other servers of the
// family do not promise these catalogs.
func (r *Reader) readViewRulesAndStatistics(ctx context.Context, schemaName string, of map[viewID]*catalog.ViewParts) error {
	if r.dialect != platform.Postgres {
		return nil
	}
	const query = `
		SELECT c.relname AS relation, 'RULE' AS kind, n.nspname AS object_schema, rule.rulename AS name,
		       pg_get_ruledef(rule.oid) AS statement,
		       COALESCE(obj_description(rule.oid, 'pg_rewrite'), '') AS comment
		FROM pg_rewrite rule
		JOIN pg_class c ON c.oid = rule.ev_class
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relkind = 'v' AND rule.rulename <> '_RETURN'
		UNION ALL
		SELECT c.relname, 'STATISTICS', owner.nspname, stats.stxname,
		       pg_get_statisticsobjdef(stats.oid),
		       COALESCE(obj_description(stats.oid, 'pg_statistic_ext'), '')
		FROM pg_statistic_ext stats
		JOIN pg_class c ON c.oid = stats.stxrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_namespace owner ON owner.oid = stats.stxnamespace
		WHERE n.nspname = $1 AND c.relkind = 'm'
		ORDER BY relation, kind, object_schema, name`
	if err := r.eachRow(ctx, query, schemaName, func(rows *sql.Rows) error {
		var name string
		var object catalog.ViewAttachment
		if err := rows.Scan(&name, &object.Kind, &object.Schema, &object.Name, &object.Statement, &object.Comment); err != nil {
			return err
		}
		object.Schema = r.outputSchema(object.Schema)
		if view := of[viewID{schema: r.outputSchema(schemaName), name: name}]; view != nil {
			view.Attached = append(view.Attached, object)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("read view rules and statistics in schema %q: %w", schemaName, err)
	}
	return nil
}

// readViewPartDependencies adds what each part of the views in schemaName
// names, from the server's own record of dependencies: the columns of the view
// and every other relation, column and routine. The text of a statement would
// answer for the plain cases only: an index on an expression, a predicate and a
// rule name columns the text spells in their own way.
//
// Only PostgreSQL is asked, as for the rules. An object in pg_catalog is left
// out: no plan removes one.
func (r *Reader) readViewPartDependencies(ctx context.Context, schemaName string, of map[viewID]*catalog.ViewParts) error {
	if r.dialect != platform.Postgres {
		return nil
	}
	const query = `
		WITH part AS (
			SELECT 'INDEX' AS kind, 'pg_class'::regclass AS class, i.indexrelid AS id, i.indrelid AS relation, c.relname::text AS name
			FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
			UNION ALL
			SELECT 'RULE', 'pg_rewrite'::regclass, rule.oid, rule.ev_class, rule.rulename::text FROM pg_rewrite rule WHERE rule.rulename <> '_RETURN'
			UNION ALL
			SELECT 'STATISTICS', 'pg_statistic_ext'::regclass, stats.oid, stats.stxrelid, stats.stxname::text FROM pg_statistic_ext stats
			UNION ALL
			SELECT 'DEFAULT', 'pg_attrdef'::regclass, d.oid, d.adrelid, a.attname::text
			FROM pg_attrdef d JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
		)
		SELECT DISTINCT v.relname::text AS relation, part.kind, part.name, dep.refobjid = v.oid AND dep.refclassid = 'pg_class'::regclass AS own,
		       p.oid IS NOT NULL AS routine, COALESCE(tn.nspname, pn.nspname)::text AS object_schema, COALESCE(t.relname, p.proname)::text AS object,
		       COALESCE(a.attname::text, '') AS object_column, COALESCE(a.attnum, 0) AS position,
		       COALESCE(pg_get_function_identity_arguments(p.oid), '') AS arguments
		FROM part
		JOIN pg_class v ON v.oid = part.relation AND v.relkind IN ('v', 'm')
		JOIN pg_namespace n ON n.oid = v.relnamespace
		JOIN pg_depend dep ON dep.classid = part.class AND dep.objid = part.id
		LEFT JOIN pg_class t ON dep.refclassid = 'pg_class'::regclass AND t.oid = dep.refobjid
		LEFT JOIN pg_namespace tn ON tn.oid = t.relnamespace
		LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = dep.refobjsubid AND a.attnum > 0
		LEFT JOIN pg_proc p ON dep.refclassid = 'pg_proc'::regclass AND p.oid = dep.refobjid
		LEFT JOIN pg_namespace pn ON pn.oid = p.pronamespace
		WHERE n.nspname = $1
		  AND COALESCE(tn.nspname, pn.nspname) <> 'pg_catalog'
		ORDER BY relation, kind, name, own, routine, object_schema, object, position, arguments`
	if err := r.eachRow(ctx, query, schemaName, func(rows *sql.Rows) error {
		var relation, kind, name string
		var own bool
		var position int
		var read catalog.ViewPartRead
		if err := rows.Scan(&relation, &kind, &name, &own, &read.Routine, &read.Schema, &read.Name, &read.Column, &position, &read.Arguments); err != nil {
			return err
		}
		view := of[viewID{schema: r.outputSchema(schemaName), name: relation}]
		if view == nil {
			return nil
		}
		read.Schema = r.outputSchema(read.Schema)
		switch {
		case kind == "DEFAULT" && own:
			// A default names no column of its own view.
		case kind == "DEFAULT":
			noteDefaultRead(view, name, read)
		case own:
			notePartColumn(view, catalog.ViewAttachmentKind(kind), name, read.Column)
		default:
			notePartRead(view, catalog.ViewAttachmentKind(kind), name, read)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("read what the parts of the views name in schema %q: %w", schemaName, err)
	}
	return nil
}

// noteDefaultRead records read among the objects the default of column names.
func noteDefaultRead(view *catalog.ViewParts, column string, read catalog.ViewPartRead) {
	at := slices.IndexFunc(view.Columns, func(held catalog.ViewColumn) bool { return held.Name == column })
	if at >= 0 {
		view.Columns[at].DefaultReads = append(view.Columns[at].DefaultReads, read)
	}
}

// notePartRead records read, an object other than the view, on the part of view
// that kind and name identify.
func notePartRead(view *catalog.ViewParts, kind catalog.ViewAttachmentKind, name string, read catalog.ViewPartRead) {
	if part := viewPart(view, kind, name); part != nil {
		part.Reads = append(part.Reads, read)
	}
}

// notePartColumn records column, one of the view's own, on the part of view
// that kind and name identify. An empty column stands for the view as a whole.
func notePartColumn(view *catalog.ViewParts, kind catalog.ViewAttachmentKind, name, column string) {
	part := viewPart(view, kind, name)
	if part != nil && column != "" && !slices.Contains(part.Columns, column) {
		part.Columns = append(part.Columns, column)
	}
}

func viewPart(view *catalog.ViewParts, kind catalog.ViewAttachmentKind, name string) *catalog.ViewAttachment {
	at := slices.IndexFunc(view.Attached, func(part catalog.ViewAttachment) bool { return part.Kind == kind && part.Name == name })
	if at < 0 {
		return nil
	}
	return &view.Attached[at]
}

// eachRow runs query for one schema, with any further arguments after it, and
// calls visit for each row of its answer. A result set that ends early is an
// error, not a short answer.
func (r *Reader) eachRow(ctx context.Context, query, schemaName string, visit func(*sql.Rows) error, arguments ...any) error {
	rows, err := r.db.QueryContext(ctx, query, append([]any{schemaName}, arguments...)...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := visit(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// creationObjectTypes maps the classes ALTER DEFAULT PRIVILEGES names onto the
// object types a grant names.
var creationObjectTypes = map[string]string{
	"TABLES": "TABLE", "SEQUENCES": "SEQUENCE", "FUNCTIONS": "FUNCTION", "TYPES": "TYPE", "SCHEMAS": "SCHEMA",
}

// creationPrivileges is what the default privileges in rows change on an
// object role creates; see [catalog.Database.CreationPrivileges]. The server
// applies the defaults of the creating role alone, not those of the roles it
// is a member of.
func creationPrivileges(role string, rows []defaultPrivilegeRow) []catalog.CreationPrivilege {
	var privileges []catalog.CreationPrivilege
	for _, row := range rows {
		objectType, granted := creationObjectTypes[row.ObjectType]
		if role == "" || row.Grantor != role || !granted {
			continue
		}
		privileges = append(privileges, catalog.CreationPrivilege{
			Schema: row.Schema, ObjectType: objectType, Role: row.Grantee, Privilege: row.Privilege,
			WithOption: row.WithOption, Withheld: row.Revoked,
		})
	}
	return privileges
}
