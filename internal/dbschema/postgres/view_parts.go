package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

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

// readRoutineOwners records the role that owns each routine of schema. A
// server that does not report one, as CockroachDB does not for every routine,
// leaves the owner empty.
func (r *Reader) readRoutineOwners(ctx context.Context, schema *catalog.Database) error {
	if len(schema.Functions) == 0 {
		return nil
	}
	const query = `
		SELECT p.proname, pg_get_function_identity_arguments(p.oid), owner.rolname
		FROM pg_proc p
		JOIN pg_namespace n ON n.oid = p.pronamespace
		JOIN pg_roles owner ON owner.oid = p.proowner
		WHERE n.nspname = $1`
	type routine struct{ schema, name, arguments string }
	owners := make(map[routine]string, len(schema.Functions))
	for _, schemaName := range r.schemasToRead() {
		if err := r.eachRow(ctx, query, schemaName, func(rows *sql.Rows) error {
			held := routine{schema: r.outputSchema(schemaName)}
			var owner string
			if err := rows.Scan(&held.name, &held.arguments, &owner); err != nil {
				return err
			}
			owners[held] = owner
			return nil
		}); err != nil {
			return fmt.Errorf("read routine owners in schema %q: %w", schemaName, err)
		}
	}
	for i := range schema.Functions {
		function := &schema.Functions[i]
		if function.IdentityArguments != nil {
			function.Owner = owners[routine{schema: function.Schema, name: function.Name, arguments: *function.IdentityArguments}]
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
		if err := rows.Scan(&name, &column.Name, &column.Default, &column.Comment); err != nil {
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
		       COALESCE(obj_description(rule.oid, 'pg_rewrite'), '') AS comment,
		       '[]' AS columns
		FROM pg_rewrite rule
		JOIN pg_class c ON c.oid = rule.ev_class
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relkind = 'v' AND rule.rulename <> '_RETURN'
		UNION ALL
		SELECT c.relname, 'STATISTICS', owner.nspname, stats.stxname,
		       pg_get_statisticsobjdef(stats.oid),
		       COALESCE(obj_description(stats.oid, 'pg_statistic_ext'), ''),
		       COALESCE((SELECT json_agg(a.attname ORDER BY a.attnum)::text FROM pg_attribute a
		                 WHERE a.attrelid = stats.stxrelid AND a.attnum = ANY (stats.stxkeys)), '[]')
		FROM pg_statistic_ext stats
		JOIN pg_class c ON c.oid = stats.stxrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_namespace owner ON owner.oid = stats.stxnamespace
		WHERE n.nspname = $1 AND c.relkind = 'm'
		ORDER BY relation, kind, object_schema, name`
	if err := r.eachRow(ctx, query, schemaName, func(rows *sql.Rows) error {
		var name, columns string
		var object catalog.ViewAttachment
		if err := rows.Scan(&name, &object.Kind, &object.Schema, &object.Name, &object.Statement, &object.Comment, &columns); err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(columns), &object.Columns); err != nil {
			return fmt.Errorf("decode the columns of %s: %w", object.Name, err)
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

// eachRow runs query for one schema and calls visit for each row of its
// answer. A result set that ends early is an error, not a short answer.
func (r *Reader) eachRow(ctx context.Context, query, schemaName string, visit func(*sql.Rows) error) error {
	rows, err := r.db.QueryContext(ctx, query, schemaName)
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
