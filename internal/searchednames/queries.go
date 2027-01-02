package searchednames

// objects lists what a definition can name, one row for each object: its catalog
// and oid, kind, type, schema and name, and for a function and an operator the
// types it takes, a line for each. An array has the name of its element, and is
// no object of its own.
const objects = `WITH typed AS (
	SELECT t.oid, t.typcategory::text || ' ' || n.nspname::text || '.' || t.typname::text AS line
	FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
), named AS (
	SELECT 'pg_catalog.pg_class'::regclass::oid AS catalog, c.oid AS oid, 'relation' AS kind,
		CASE c.relkind WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized_view' WHEN 'S' THEN 'sequence' WHEN 'f' THEN 'foreign_table' ELSE 'table' END AS type,
		c.relnamespace AS namespace, c.relname::text AS name, '' AS arguments, 0 AS optional, false AS variadic
	FROM pg_catalog.pg_class c WHERE c.relkind IN ('r', 'p', 'f', 'v', 'm', 'S')
	UNION ALL
	SELECT 'pg_catalog.pg_type'::regclass::oid, t.oid, 'type',
		CASE WHEN t.typtype = 'e' THEN 'enum' WHEN t.typtype = 'd' THEN 'domain' WHEN t.typtype = 'r' THEN 'range'
			WHEN c.relkind = 'c' THEN 'composite_type' WHEN c.relkind IN ('r', 'p') THEN 'table' WHEN c.relkind = 'v' THEN 'view'
			WHEN c.relkind = 'm' THEN 'materialized_view' ELSE '' END,
		t.typnamespace, t.typname::text, '', 0, false
	FROM pg_catalog.pg_type t LEFT JOIN pg_catalog.pg_class c ON c.oid = t.typrelid WHERE NOT (t.typcategory = 'A' AND t.typelem <> 0)
	UNION ALL
	SELECT 'pg_catalog.pg_proc'::regclass::oid, p.oid, 'function', CASE p.prokind WHEN 'a' THEN 'aggregate' WHEN 'p' THEN 'procedure' ELSE 'function' END,
		p.pronamespace, p.proname::text,
		COALESCE((SELECT string_agg(typed.line, chr(10) ORDER BY a.position)
			FROM unnest(p.proargtypes::oid[]) WITH ORDINALITY AS a(type, position) JOIN typed ON typed.oid = a.type), ''),
		p.pronargdefaults::int, p.provariadic <> 0
	FROM pg_catalog.pg_proc p
	UNION ALL
	SELECT 'pg_catalog.pg_operator'::regclass::oid, o.oid, 'operator', '', o.oprnamespace, o.oprname::text,
		COALESCE(l.line, '- -') || chr(10) || COALESCE(r.line, '- -'), 0, false
	FROM pg_catalog.pg_operator o LEFT JOIN typed l ON l.oid = o.oprleft LEFT JOIN typed r ON r.oid = o.oprright
	UNION ALL
	SELECT 'pg_catalog.pg_collation'::regclass::oid, c.oid, 'collation', '', c.collnamespace, c.collname::text, '', 0, false
	FROM pg_catalog.pg_collation c
	UNION ALL
	SELECT 'pg_catalog.pg_opclass'::regclass::oid, c.oid, 'operator class', '', c.opcnamespace, c.opcname::text, '', 0, false
	FROM pg_catalog.pg_opclass c
	UNION ALL
	SELECT 'pg_catalog.pg_ts_config'::regclass::oid, c.oid, 'text search configuration', '', c.cfgnamespace, c.cfgname::text, '', 0, false
	FROM pg_catalog.pg_ts_config c
	UNION ALL
	SELECT 'pg_catalog.pg_ts_dict'::regclass::oid, d.oid, 'text search dictionary', '', d.dictnamespace, d.dictname::text, '', 0, false
	FROM pg_catalog.pg_ts_dict d
), object AS (
	SELECT named.catalog, named.oid, named.kind, named.type, n.nspname::text AS schema, named.name, named.arguments, named.optional, named.variadic
	FROM named JOIN pg_catalog.pg_namespace n ON n.oid = named.namespace
)`

// objectColumns are the columns of an object o that [Object] takes.
const objectColumns = `o.kind, o.type, o.schema, o.name, o.arguments, o.optional, o.variadic, COALESCE((
	SELECT e.extname::text FROM pg_catalog.pg_depend m JOIN pg_catalog.pg_extension e ON e.oid = m.refobjid
	WHERE m.classid = o.catalog AND m.objid = o.oid AND m.deptype = 'e' LIMIT 1), '')`

const heldQuery = objects + `
SELECT ` + objectColumns + `
FROM object o
`

// usedQuery lists each definition u and the objects its text names. The server
// records what a definition depends on, and leaves its own objects out. The body
// of a function that is a string is none of them.
//
// A definition is one that Ptah plans with the text the server prints. The query
// leaves out the function a trigger runs, a foreign key, a partition and a child
// table, whose tables and functions a plan names with their schema. So are
// the functions and the operator of an aggregate, and its types are not. It leaves
// out an operator and a rule too, which no plan creates, and what
// belongs to an extension or to a range type. A partition is no definition of the
// columns, indexes, checks and triggers it has from its parent. A table that
// inherits from another one is planned with all of them, and is. A generated
// column, a constraint, a trigger and a policy name the columns of their own table
// without the table.
//
// PostgreSQL 14 and earlier record what a generated column uses as an automatic
// dependency of the column.
const usedQuery = objects + `, definition AS (
	SELECT 'pg_catalog.pg_class'::regclass::oid AS catalog, c.oid AS oid, c.relnamespace AS namespace,
		CASE COALESCE(t.relkind, c.relkind) WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized_view' WHEN 'c' THEN 'composite_type'
			WHEN 'f' THEN 'foreign_table' ELSE 'table' END AS type,
		COALESCE(t.relname, c.relname)::text AS name,
		CASE WHEN i.indrelid IS NULL THEN '' ELSE 'index' END AS part, CASE WHEN i.indrelid IS NULL THEN '' ELSE c.relname::text END AS part_name, 0 AS runs, 0 AS own
	FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid LEFT JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
	UNION ALL
	SELECT 'pg_catalog.pg_type'::regclass::oid, t.oid, t.typnamespace, CASE t.typtype WHEN 'd' THEN 'domain' ELSE 'range' END, t.typname::text, '', '', 0, 0
	FROM pg_catalog.pg_type t WHERE t.typtype IN ('d', 'r')
	UNION ALL
	SELECT 'pg_catalog.pg_proc'::regclass::oid, p.oid, p.pronamespace, CASE p.prokind WHEN 'p' THEN 'procedure' WHEN 'a' THEN 'aggregate' ELSE 'function' END, p.proname::text, '', '', 0, 0
	FROM pg_catalog.pg_proc p WHERE NOT EXISTS (
		SELECT 1 FROM pg_catalog.pg_depend m WHERE m.classid = 'pg_catalog.pg_proc'::regclass AND m.objid = p.oid AND m.deptype = 'i')
	UNION ALL
	SELECT 'pg_catalog.pg_constraint'::regclass::oid, k.oid, k.connamespace, CASE WHEN c.oid IS NULL THEN 'domain' ELSE 'table' END,
		COALESCE(c.relname, t.typname)::text, CASE WHEN c.oid IS NULL THEN '' ELSE 'constraint' END, CASE WHEN c.oid IS NULL THEN '' ELSE k.conname::text END, 0, k.conrelid::bigint
	FROM pg_catalog.pg_constraint k LEFT JOIN pg_catalog.pg_class c ON c.oid = k.conrelid LEFT JOIN pg_catalog.pg_type t ON t.oid = k.contypid
	WHERE k.contype <> 'f' AND (k.conislocal OR NOT COALESCE(c.relispartition, false))
	UNION ALL
	SELECT 'pg_catalog.pg_attrdef'::regclass::oid, d.oid, c.relnamespace, 'table', c.relname::text, 'column', a.attname::text, 0, d.adrelid::bigint
	FROM pg_catalog.pg_attrdef d JOIN pg_catalog.pg_class c ON c.oid = d.adrelid JOIN pg_catalog.pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
	WHERE NOT c.relispartition
	UNION ALL
	SELECT 'pg_catalog.pg_rewrite'::regclass::oid, r.oid, c.relnamespace, CASE c.relkind WHEN 'm' THEN 'materialized_view' ELSE 'view' END, c.relname::text, '', '', 0, 0
	FROM pg_catalog.pg_rewrite r JOIN pg_catalog.pg_class c ON c.oid = r.ev_class WHERE c.relkind IN ('v', 'm') AND r.rulename = '_RETURN'
	UNION ALL
	SELECT 'pg_catalog.pg_trigger'::regclass::oid, t.oid, c.relnamespace, CASE c.relkind WHEN 'v' THEN 'view' ELSE 'table' END, c.relname::text, 'trigger', t.tgname::text, t.tgfoid::bigint, t.tgrelid::bigint
	FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid WHERE NOT t.tgisinternal
	UNION ALL
	SELECT 'pg_catalog.pg_policy'::regclass::oid, p.oid, c.relnamespace, 'table', c.relname::text, 'policy', p.polname::text, 0, p.polrelid::bigint
	FROM pg_catalog.pg_policy p JOIN pg_catalog.pg_class c ON c.oid = p.polrelid
), uses AS (
	SELECT DISTINCT n.nspname::text AS schema, definition.type, definition.name,
		CASE WHEN a.attname IS NULL THEN definition.part ELSE 'column' END AS part, COALESCE(a.attname::text, definition.part_name) AS part_name,
		d.refclassid AS catalog, COALESCE(t.typelem, d.refobjid) AS oid
	FROM pg_catalog.pg_depend d
	JOIN definition ON definition.catalog = d.classid AND definition.oid = d.objid
	JOIN pg_catalog.pg_namespace n ON n.oid = definition.namespace
	LEFT JOIN pg_catalog.pg_attribute a ON d.classid = 'pg_catalog.pg_class'::regclass AND definition.type = 'table' AND definition.part = ''
		AND a.attrelid = d.objid AND a.attnum = d.objsubid AND d.objsubid <> 0
	LEFT JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
	LEFT JOIN pg_catalog.pg_type t ON d.refclassid = 'pg_catalog.pg_type'::regclass AND t.oid = d.refobjid AND t.typcategory = 'A' AND t.typelem <> 0
	WHERE (d.deptype = 'n' OR d.deptype = 'a' AND a.attname IS NOT NULL) AND NOT COALESCE(c.relispartition, false)
	AND NOT (d.classid = 'pg_catalog.pg_class'::regclass AND d.refclassid = 'pg_catalog.pg_class'::regclass)
	AND NOT (d.refclassid = 'pg_catalog.pg_proc'::regclass AND d.refobjid::bigint = definition.runs)
	AND NOT (d.refclassid = 'pg_catalog.pg_class'::regclass AND d.refobjid::bigint = definition.own)
	AND NOT (definition.type = 'aggregate' AND d.refclassid IN ('pg_catalog.pg_proc'::regclass, 'pg_catalog.pg_operator'::regclass))
	AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend m WHERE m.classid = d.classid AND m.objid = d.objid AND m.deptype IN ('e', 'P', 'S', 'I'))
)
SELECT DISTINCT u.type, u.schema, u.name, u.part, u.part_name, ` + objectColumns + `
FROM uses u JOIN object o ON o.catalog = u.catalog AND o.oid = u.oid
`
