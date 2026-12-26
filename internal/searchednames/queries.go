package searchednames

// objects lists what a definition can name, one row for each object:
// its catalog and oid, kind, schema and name, and for a function and an operator
// the types it takes, a line for each. An array has the name of its element, and
// is no object of its own.
const objects = `WITH typed AS (
	SELECT t.oid, t.typcategory::text || ' ' || n.nspname::text || '.' || t.typname::text AS line
	FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
), named AS (
	SELECT 'pg_catalog.pg_class'::regclass::oid AS catalog, c.oid AS oid, 'relation' AS kind, c.relnamespace AS namespace, c.relname::text AS name,
		false AS aggregate, '' AS arguments, 0 AS optional, false AS variadic
	FROM pg_catalog.pg_class c WHERE c.relkind IN ('r', 'p', 'f', 'v', 'm', 'S')
	UNION ALL
	SELECT 'pg_catalog.pg_type'::regclass::oid, t.oid, 'type', t.typnamespace, t.typname::text, false, '', 0, false
	FROM pg_catalog.pg_type t WHERE NOT (t.typcategory = 'A' AND t.typelem <> 0)
	UNION ALL
	SELECT 'pg_catalog.pg_proc'::regclass::oid, p.oid, 'function', p.pronamespace, p.proname::text, p.prokind = 'a',
		COALESCE((SELECT string_agg(typed.line, chr(10) ORDER BY a.position)
			FROM unnest(p.proargtypes::oid[]) WITH ORDINALITY AS a(type, position) JOIN typed ON typed.oid = a.type), ''),
		p.pronargdefaults::int, p.provariadic <> 0
	FROM pg_catalog.pg_proc p
	UNION ALL
	SELECT 'pg_catalog.pg_operator'::regclass::oid, o.oid, 'operator', o.oprnamespace, o.oprname::text, false,
		COALESCE(l.line, '- -') || chr(10) || COALESCE(r.line, '- -'), 0, false
	FROM pg_catalog.pg_operator o LEFT JOIN typed l ON l.oid = o.oprleft LEFT JOIN typed r ON r.oid = o.oprright
	UNION ALL
	SELECT 'pg_catalog.pg_collation'::regclass::oid, c.oid, 'collation', c.collnamespace, c.collname::text, false, '', 0, false
	FROM pg_catalog.pg_collation c
	UNION ALL
	SELECT 'pg_catalog.pg_opclass'::regclass::oid, c.oid, 'operator class', c.opcnamespace, c.opcname::text, false, '', 0, false
	FROM pg_catalog.pg_opclass c
	UNION ALL
	SELECT 'pg_catalog.pg_ts_config'::regclass::oid, c.oid, 'text search configuration', c.cfgnamespace, c.cfgname::text, false, '', 0, false
	FROM pg_catalog.pg_ts_config c
	UNION ALL
	SELECT 'pg_catalog.pg_ts_dict'::regclass::oid, d.oid, 'text search dictionary', d.dictnamespace, d.dictname::text, false, '', 0, false
	FROM pg_catalog.pg_ts_dict d
), object AS (
	SELECT named.catalog, named.oid, named.kind, n.nspname::text AS schema, named.name, named.aggregate, named.arguments, named.optional, named.variadic
	FROM named JOIN pg_catalog.pg_namespace n ON n.oid = named.namespace
)`

// objectColumns are the columns readObjects scans, of an object o.
const objectColumns = `o.kind, o.schema, o.name, o.aggregate, o.arguments, o.optional, o.variadic, COALESCE((
	SELECT e.extname::text FROM pg_catalog.pg_depend m JOIN pg_catalog.pg_extension e ON e.oid = m.refobjid
	WHERE m.classid = o.catalog AND m.objid = o.oid AND m.deptype = 'e' LIMIT 1), '')`

const heldQuery = objects + `
SELECT ` + objectColumns + `
FROM object o
`

// usedQuery lists the objects that each definition of a schema u.schema depends
// on. The server records them for a default, a CHECK, an index, a policy, a
// trigger, a view, a column, a type and the signature of a function, and leaves
// its own objects out. The body of a function that is a string is not one of
// them. An object that belongs to an extension defines nothing here.
const usedQuery = objects + `, definition AS (
	SELECT 'pg_catalog.pg_class'::regclass::oid AS catalog, c.oid AS oid, c.relnamespace AS namespace FROM pg_catalog.pg_class c
	UNION ALL SELECT 'pg_catalog.pg_type'::regclass::oid, t.oid, t.typnamespace FROM pg_catalog.pg_type t
	UNION ALL SELECT 'pg_catalog.pg_proc'::regclass::oid, p.oid, p.pronamespace FROM pg_catalog.pg_proc p
	UNION ALL SELECT 'pg_catalog.pg_operator'::regclass::oid, o.oid, o.oprnamespace FROM pg_catalog.pg_operator o
	UNION ALL SELECT 'pg_catalog.pg_constraint'::regclass::oid, c.oid, c.connamespace FROM pg_catalog.pg_constraint c WHERE c.contype <> 'f'
	UNION ALL SELECT 'pg_catalog.pg_attrdef'::regclass::oid, d.oid, c.relnamespace FROM pg_catalog.pg_attrdef d JOIN pg_catalog.pg_class c ON c.oid = d.adrelid
	UNION ALL SELECT 'pg_catalog.pg_rewrite'::regclass::oid, r.oid, c.relnamespace FROM pg_catalog.pg_rewrite r JOIN pg_catalog.pg_class c ON c.oid = r.ev_class
	UNION ALL SELECT 'pg_catalog.pg_trigger'::regclass::oid, t.oid, c.relnamespace FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
	UNION ALL SELECT 'pg_catalog.pg_policy'::regclass::oid, p.oid, c.relnamespace FROM pg_catalog.pg_policy p JOIN pg_catalog.pg_class c ON c.oid = p.polrelid
), uses AS (
	SELECT DISTINCT n.nspname::text AS schema, d.refclassid AS catalog, COALESCE(t.typelem, d.refobjid) AS oid
	FROM pg_catalog.pg_depend d
	JOIN definition ON definition.catalog = d.classid AND definition.oid = d.objid
	JOIN pg_catalog.pg_namespace n ON n.oid = definition.namespace
	LEFT JOIN pg_catalog.pg_type t ON d.refclassid = 'pg_catalog.pg_type'::regclass AND t.oid = d.refobjid AND t.typcategory = 'A' AND t.typelem <> 0
	WHERE d.deptype = 'n' AND NOT (d.classid = 'pg_catalog.pg_class'::regclass AND d.refclassid = 'pg_catalog.pg_class'::regclass)
	AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend m WHERE m.classid = d.classid AND m.objid = d.objid AND m.deptype = 'e')
)
SELECT DISTINCT ` + objectColumns + `
FROM uses u JOIN object o ON o.catalog = u.catalog AND o.oid = u.oid
`
