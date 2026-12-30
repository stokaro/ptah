package postgres

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// readColumnDependents records the policies and the triggers that read a column
// of a table of schema, as pg_depend holds them: the columns of a policy's
// conditions, whichever tables they read, and those of a trigger's UPDATE OF
// list and WHEN condition. PostgreSQL refuses to change the type of such a
// column. The text of a condition names more than its columns: a function, a
// type or a column of another table has the same name with no sign of it.
//
// CockroachDB keeps no such rows, and the description then says that the read
// did not look.
func (r *Reader) readColumnDependents(ctx context.Context, schema *catalog.Database) error {
	if r.dialect == platform.CockroachDB || !r.caps.Has(capability.PostgresCatalogFunctions) {
		return nil
	}
	const query = `
		SELECT t.relname, o.kind, o.name, hn.nspname, h.relname, a.attname
		FROM (
			SELECT 'pg_policy'::regclass AS class, oid, '` + string(catalog.ColumnDependentPolicy) + `' AS kind, polname AS name, polrelid AS host FROM pg_policy
			UNION ALL
			SELECT 'pg_trigger'::regclass, oid, '` + string(catalog.ColumnDependentTrigger) + `', tgname, tgrelid FROM pg_trigger WHERE NOT tgisinternal
		) o
		JOIN pg_depend d ON d.classid = o.class AND d.objid = o.oid AND d.refclassid = 'pg_class'::regclass AND d.refobjsubid > 0
		JOIN pg_class t ON t.oid = d.refobjid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid
		JOIN pg_class h ON h.oid = o.host
		JOIN pg_namespace hn ON hn.oid = h.relnamespace
		WHERE n.nspname = $1
		GROUP BY 1, 2, 3, 4, 5, 6
		ORDER BY 1, 2, 4, 5, 3, 6`
	for _, schemaName := range r.catalogScopes() {
		err := r.eachRow(ctx, query, schemaName, func(rows *catalogRows) error {
			var dependent catalog.ColumnDependent
			var hostSchema, host, column string
			if err := rows.Scan(&dependent.Table, &dependent.Kind, &dependent.Name, &hostSchema, &host, &column); err != nil {
				return err
			}
			dependent.Schema = r.outputSchema(rows.schema)
			dependent.Host, dependent.Columns = catalog.QualifyTableName(r.referencedSchema(hostSchema), host), []string{column}
			if last := len(schema.ColumnDependents) - 1; last >= 0 && sameDependent(schema.ColumnDependents[last], dependent) {
				schema.ColumnDependents[last].Columns = append(schema.ColumnDependents[last].Columns, column)
				return nil
			}
			schema.ColumnDependents = append(schema.ColumnDependents, dependent)
			return nil
		})
		if err != nil {
			return fmt.Errorf("read what reads the columns of schema %q: %w", schemaName, err)
		}
	}
	schema.ColumnReadersRead = true
	return nil
}

// sameDependent reports whether a and b are one object that reads one table.
func sameDependent(a, b catalog.ColumnDependent) bool {
	return a.Schema == b.Schema && a.Table == b.Table && a.Kind == b.Kind && a.Name == b.Name && a.Host == b.Host
}
