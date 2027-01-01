package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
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
//
// Each catalog is an outer join on the class and the oid a row names, so the
// planner keeps the number of pg_depend rows as its estimate through all of
// them and hashes each catalog once. Two shapes that read more plainly do not
// hold. A LATERAL block with a branch for each class is estimated as if every
// branch ran for every row: at 100 tables that passes jit_above_cost, and
// compiling the query takes most of its time. A UNION ALL of the branches,
// joined on class and oid, is estimated at one row, and the nested loop chosen
// for it took 5 s at 500 tables, measured on PostgreSQL 16.16, where this form
// takes 11 ms.
const dependenciesQuery = `
	SELECT DISTINCT edge.dependent_kind, dependent_schema.nspname, edge.dependent_name,
		CASE edge.dependent_kind WHEN 'function' THEN pg_get_function_identity_arguments(edge.objid) ELSE '' END,
		edge.referenced_kind, referenced_schema.nspname, edge.referenced_name,
		CASE edge.referenced_kind WHEN 'function' THEN pg_get_function_identity_arguments(edge.refobjid) ELSE '' END
	FROM (
		SELECT d.objid, d.refobjid,
			CASE WHEN dt.oid IS NOT NULL THEN 'table' WHEN dy.oid IS NOT NULL THEN 'type' ELSE 'function' END AS dependent_kind,
			COALESCE(dt.relnamespace, dy.typnamespace, df.pronamespace) AS dependent_namespace,
			COALESCE(dt.relname, dy.typname, df.proname)::text AS dependent_name,
			CASE WHEN rf.oid IS NOT NULL THEN 'function' WHEN ry.oid IS NOT NULL THEN 'type' ELSE 'sequence' END AS referenced_kind,
			COALESCE(rf.pronamespace, ry.typnamespace, rs.relnamespace) AS referenced_namespace,
			COALESCE(rf.proname, ry.typname, rs.relname)::text AS referenced_name
		FROM pg_depend d
		LEFT JOIN pg_class c ON d.classid = 'pg_class'::regclass AND c.oid = d.objid
		LEFT JOIN pg_index i ON d.classid = 'pg_class'::regclass AND i.indexrelid = d.objid
		LEFT JOIN pg_attrdef a ON d.classid = 'pg_attrdef'::regclass AND a.oid = d.objid
		LEFT JOIN pg_constraint k ON d.classid = 'pg_constraint'::regclass AND k.oid = d.objid
		LEFT JOIN pg_policy p ON d.classid = 'pg_policy'::regclass AND p.oid = d.objid
		LEFT JOIN pg_trigger g ON d.classid = 'pg_trigger'::regclass AND g.oid = d.objid
		LEFT JOIN pg_proc df ON d.classid = 'pg_proc'::regclass AND df.oid = d.objid
		LEFT JOIN pg_class dt ON dt.oid = COALESCE(CASE WHEN c.relkind IN ('r', 'p') THEN c.oid END,
			i.indrelid, a.adrelid, k.conrelid, p.polrelid, g.tgrelid)
		LEFT JOIN pg_type y ON d.classid = 'pg_type'::regclass AND y.oid = d.objid AND y.typtype IN ('c', 'd', 'e', 'r')
		LEFT JOIN pg_type dy ON dy.oid = COALESCE(CASE WHEN c.relkind = 'c' THEN c.reltype END, k.contypid, y.oid)
		LEFT JOIN pg_proc rf ON d.refclassid = 'pg_proc'::regclass AND rf.oid = d.refobjid
		LEFT JOIN pg_type named ON d.refclassid = 'pg_type'::regclass AND named.oid = d.refobjid
		LEFT JOIN pg_type ry ON ry.oid = CASE WHEN named.typtype = 'b' AND named.typcategory = 'A' THEN named.typelem ELSE named.oid END
			AND ry.typtype IN ('c', 'd', 'e', 'r')
		LEFT JOIN pg_class rr ON rr.oid = ry.typrelid
		LEFT JOIN pg_class rs ON d.refclassid = 'pg_class'::regclass AND rs.oid = d.refobjid AND rs.relkind = 'S'
		WHERE d.deptype = 'n'
			AND d.classid IN ('pg_class'::regclass, 'pg_attrdef'::regclass, 'pg_constraint'::regclass,
				'pg_policy'::regclass, 'pg_trigger'::regclass, 'pg_type'::regclass, 'pg_proc'::regclass)
			AND d.refclassid IN ('pg_proc'::regclass, 'pg_type'::regclass, 'pg_class'::regclass)
			AND (ry.typtype IS DISTINCT FROM 'c' OR rr.relkind = 'c')
	) edge
	JOIN pg_namespace dependent_schema ON dependent_schema.oid = edge.dependent_namespace
	JOIN pg_namespace referenced_schema ON referenced_schema.oid = edge.referenced_namespace
	WHERE dependent_schema.nspname IN (%[1]s)
		AND referenced_schema.nspname IN (%[1]s)
		AND ((edge.dependent_kind, edge.dependent_namespace, edge.dependent_name)
				IS DISTINCT FROM (edge.referenced_kind, edge.referenced_namespace, edge.referenced_name)
			OR edge.dependent_kind = 'function' AND edge.objid <> edge.refobjid)
	ORDER BY 1, 2, 3, 4, 5, 6, 7, 8`

// readDependencies records in schema what pg_depend says each object of the
// schemas read depends on; see [catalog.Database.Dependencies].
//
// It reads nothing on CockroachDB, whose pg_depend records no edge from a
// table's objects to a routine. Measured on CockroachDB v26.4.1: with an expression index, a partial-index
// predicate, a policy and a default each calling a function of their own,
// pg_depend holds no row with pg_proc on either side, and the server still
// refuses each DROP FUNCTION with SQLSTATE 2BP01. Recorded as read, that
// empty answer would tell a comparison that the table needs nothing, so the
// map stays nil and the comparison reads the expressions instead.
func (r *Reader) readDependencies(ctx context.Context, schema *catalog.Database) error {
	if r.dialect == platform.CockroachDB {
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
