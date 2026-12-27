package postgres

// postgresSerialOptions identifies a sequence that SERIAL would recreate.
// The ownership and direct default dependency are checked separately by the
// catalog query. PostgreSQL chooses a different name when the ordinary one
// is taken. In that case, as with a renamed or tuned sequence, the actual
// name and full options are needed for a faithful export.
const postgresSerialOptions = `
		c.relname = owner_tbl.relname || '_' || owner_col.attname || '_seq'
		AND n.nspname = owner_ns.nspname
		AND s.seqtypid = owner_col.atttypid
		AND s.seqstart = 1 AND s.seqincrement = 1 AND s.seqmin = 1
		AND s.seqmax = CASE owner_col_type.typname
			WHEN 'int2' THEN 32767::bigint
			WHEN 'int4' THEN 2147483647::bigint
			WHEN 'int8' THEN 9223372036854775807::bigint
		END
		AND s.seqcache = 1 AND NOT s.seqcycle
		AND obj_description(c.oid, 'pg_class') IS NULL`
