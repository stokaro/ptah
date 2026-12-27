package postgres

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/readscope"
)

// A user-declared NOT VISIBLE column has the same hidden flag as CockroachDB's
// automatic columns. Before the ordinary reader filters that flag, detect
// attributes the table definition owns. Row IDs, TTL expiration and hash
// shards have characteristic generated definitions.
const userHiddenColumnsQuery = `
SELECT c.relname, a.attname
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')
  AND a.attnum > 0 AND NOT a.attisdropped AND a.attishidden
  AND NOT (
    (a.attname = 'rowid' AND COALESCE(pg_get_expr(d.adbin, d.adrelid), '') LIKE 'unique_rowid()%')
    OR (a.attname = 'crdb_internal_expiration'
        AND COALESCE(array_to_json(c.reloptions)::text, '') LIKE '%ttl_expire_after=%')
    OR (a.attname ~ '^crdb_internal_.+_shard_[0-9]+$'
        AND COALESCE(pg_get_expr(d.adbin, d.adrelid), '') LIKE '%fnv32%')
  )
ORDER BY c.relname, a.attnum`

func (r *Reader) refuseUserHiddenColumns(ctx context.Context) error {
	if !r.hasHiddenColumns() || !readscope.Needs(ctx, readscope.Tables) {
		return nil
	}
	for _, schema := range r.schemasToRead() {
		if err := r.refuseUserHiddenColumnsInSchema(ctx, schema); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reader) refuseUserHiddenColumnsInSchema(ctx context.Context, schema string) error {
	rows, err := r.db.QueryContext(ctx, userHiddenColumnsQuery, schema)
	if err != nil {
		return fmt.Errorf("read CockroachDB column visibility: %w", err)
	}
	defer rows.Close()

	scope := readscope.Read{Dialect: r.dialect, Current: r.schema}
	var hidden []string
	for rows.Next() {
		var table, column string
		if err := rows.Scan(&table, &column); err != nil {
			return err
		}
		scope.Objects = append(scope.Objects, readscope.Object{Kind: readscope.Tables, Schema: schema, Name: table})
		hidden = append(hidden, column)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for i, kept := range readscope.Keeps(ctx, scope) {
		if kept {
			return fmt.Errorf("%w: column %q of table %q is NOT VISIBLE, which Ptah does not model; leave the table out with --exclude",
				ptaherr.ErrUnsupportedFeature, hidden[i], catalog.QualifyTableName(schema, scope.Objects[i].Name))
		}
	}
	return nil
}
