package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
)

// dependenciesQuery lists the normal dependencies pg_depend records from an
// object of a table, a type or a routine to a routine, a user-defined type or
// a sequence, with both sides in the schemas the read describes (%s is their
// placeholder list, used twice).
//
// The dependent side is resolved to the object a comparison keeps: an index,
// a default, a constraint, a policy and a trigger stand for their table, a
// domain constraint for its domain, and the relation behind a composite type
// for the type. The referenced side names an array type by its element type,
// as a column of an array of an enum needs the enum. A table's row type is
// not a referenced type here: it leaves the database with the table.
const dependenciesQuery = `
	SELECT DISTINCT dependent.kind, dependent_namespace.nspname, dependent.name, dependent.arguments,
		referenced.kind, referenced_namespace.nspname, referenced.name, referenced.arguments
	FROM pg_depend d
	CROSS JOIN LATERAL (
		SELECT 'table' AS kind, c.relnamespace AS namespace, c.relname::text AS name, '' AS arguments
		FROM pg_class c
		WHERE d.classid = 'pg_class'::regclass AND c.oid = d.objid AND c.relkind IN ('r', 'p')
		UNION ALL
		SELECT 'table', t.relnamespace, t.relname::text, ''
		FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid
		WHERE d.classid = 'pg_class'::regclass AND i.indexrelid = d.objid
		UNION ALL
		SELECT 'type', ty.typnamespace, ty.typname::text, ''
		FROM pg_class c JOIN pg_type ty ON ty.oid = c.reltype
		WHERE d.classid = 'pg_class'::regclass AND c.oid = d.objid AND c.relkind = 'c'
		UNION ALL
		SELECT 'table', t.relnamespace, t.relname::text, ''
		FROM pg_attrdef a JOIN pg_class t ON t.oid = a.adrelid
		WHERE d.classid = 'pg_attrdef'::regclass AND a.oid = d.objid
		UNION ALL
		SELECT 'table', t.relnamespace, t.relname::text, ''
		FROM pg_constraint k JOIN pg_class t ON t.oid = k.conrelid
		WHERE d.classid = 'pg_constraint'::regclass AND k.oid = d.objid
		UNION ALL
		SELECT 'type', ty.typnamespace, ty.typname::text, ''
		FROM pg_constraint k JOIN pg_type ty ON ty.oid = k.contypid
		WHERE d.classid = 'pg_constraint'::regclass AND k.oid = d.objid
		UNION ALL
		SELECT 'table', t.relnamespace, t.relname::text, ''
		FROM pg_policy p JOIN pg_class t ON t.oid = p.polrelid
		WHERE d.classid = 'pg_policy'::regclass AND p.oid = d.objid
		UNION ALL
		SELECT 'table', t.relnamespace, t.relname::text, ''
		FROM pg_trigger g JOIN pg_class t ON t.oid = g.tgrelid
		WHERE d.classid = 'pg_trigger'::regclass AND g.oid = d.objid
		UNION ALL
		SELECT 'type', ty.typnamespace, ty.typname::text, ''
		FROM pg_type ty
		WHERE d.classid = 'pg_type'::regclass AND ty.oid = d.objid AND ty.typtype IN ('c', 'd', 'e', 'r')
		UNION ALL
		SELECT 'function', p.pronamespace, p.proname::text, pg_get_function_identity_arguments(p.oid)
		FROM pg_proc p
		WHERE d.classid = 'pg_proc'::regclass AND p.oid = d.objid
	) dependent
	CROSS JOIN LATERAL (
		SELECT 'function' AS kind, p.pronamespace AS namespace, p.proname::text AS name,
			pg_get_function_identity_arguments(p.oid) AS arguments
		FROM pg_proc p
		WHERE d.refclassid = 'pg_proc'::regclass AND p.oid = d.refobjid
		UNION ALL
		SELECT 'type', ty.typnamespace, ty.typname::text, ''
		FROM pg_type named
		JOIN pg_type ty ON ty.oid = CASE WHEN named.typtype = 'b' AND named.typcategory = 'A' THEN named.typelem ELSE named.oid END
		WHERE d.refclassid = 'pg_type'::regclass AND named.oid = d.refobjid AND ty.typtype IN ('c', 'd', 'e', 'r')
			AND (ty.typtype <> 'c' OR EXISTS (SELECT 1 FROM pg_class tc WHERE tc.oid = ty.typrelid AND tc.relkind = 'c'))
		UNION ALL
		SELECT 'sequence', s.relnamespace, s.relname::text, ''
		FROM pg_class s
		WHERE d.refclassid = 'pg_class'::regclass AND s.oid = d.refobjid AND s.relkind = 'S'
	) referenced
	JOIN pg_namespace dependent_namespace ON dependent_namespace.oid = dependent.namespace
	JOIN pg_namespace referenced_namespace ON referenced_namespace.oid = referenced.namespace
	WHERE d.deptype = 'n'
		AND d.classid IN ('pg_class'::regclass, 'pg_attrdef'::regclass, 'pg_constraint'::regclass,
			'pg_policy'::regclass, 'pg_trigger'::regclass, 'pg_type'::regclass, 'pg_proc'::regclass)
		AND d.refclassid IN ('pg_proc'::regclass, 'pg_type'::regclass, 'pg_class'::regclass)
		AND dependent_namespace.nspname IN (%[1]s)
		AND referenced_namespace.nspname IN (%[1]s)
		AND (dependent.kind, dependent.namespace, dependent.name, dependent.arguments)
			IS DISTINCT FROM (referenced.kind, referenced.namespace, referenced.name, referenced.arguments)
	ORDER BY 1, 2, 3, 4, 5, 6, 7, 8`

// readDependencies records in schema what pg_depend says each object of the
// schemas read depends on; see [catalog.Database.Dependencies].
//
// It reads nothing where pg_depend is missing, and nothing on CockroachDB,
// whose pg_depend records no edge from a table's objects to a routine.
// Measured on CockroachDB v26.4.1: with an expression index, a partial-index
// predicate, a policy and a default each calling a function of their own,
// pg_depend holds no row with pg_proc on either side, and the server still
// refuses each DROP FUNCTION with SQLSTATE 2BP01. Recorded as read, that
// empty answer would tell a comparison that the table needs nothing, so the
// map stays nil and the comparison reads the expressions instead.
func (r *Reader) readDependencies(ctx context.Context, schema *catalog.Database) error {
	if !r.caps.Has(capability.CatalogDependencies) || r.dialect == platform.CockroachDB {
		return nil
	}
	schemas := r.schemasToRead()
	placeholders := make([]string, len(schemas))
	args := make([]any, len(schemas))
	for index, name := range schemas {
		placeholders[index] = "$" + strconv.Itoa(index+1)
		args[index] = name
	}
	rows, err := r.db.QueryContext(ctx, fmt.Sprintf(dependenciesQuery, strings.Join(placeholders, ", ")), args...)
	if err != nil {
		return fmt.Errorf("failed to read dependencies: %w", err)
	}
	defer rows.Close()
	dependencies := make(map[catalog.DependencyObject][]catalog.DependencyObject)
	for rows.Next() {
		var dependent, referenced catalog.DependencyObject
		var dependentKind, referencedKind string
		if err := rows.Scan(&dependentKind, &dependent.Schema, &dependent.Name, &dependent.Arguments,
			&referencedKind, &referenced.Schema, &referenced.Name, &referenced.Arguments); err != nil {
			return fmt.Errorf("failed to scan dependency: %w", err)
		}
		dependent.Kind, referenced.Kind = catalog.DependencyKind(dependentKind), catalog.DependencyKind(referencedKind)
		dependent.Schema, referenced.Schema = r.outputSchema(dependent.Schema), r.outputSchema(referenced.Schema)
		dependencies[dependent] = append(dependencies[dependent], referenced)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to read dependencies: %w", err)
	}
	schema.Dependencies = dependencies
	return nil
}
