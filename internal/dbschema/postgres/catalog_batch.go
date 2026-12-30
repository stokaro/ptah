package postgres

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"regexp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/tableref"
)

// An empty scope selects every inspected schema in one PostgreSQL statement.
// normalizeSchemas never returns an empty name. Other catalogs keep their own
// parameter conventions.
func (r *Reader) catalogScopes() []string {
	names := r.schemasToRead()
	if r.dialect == platform.Postgres && len(names) > 1 {
		return []string{""}
	}
	return names
}

type catalogRows struct {
	*sql.Rows
	schema string
	batch  bool
}

func (rows *catalogRows) Scan(dest ...any) error {
	if !rows.batch {
		return rows.Rows.Scan(dest...)
	}
	var ordinal int64
	return rows.Rows.Scan(append([]any{&rows.schema, &ordinal}, dest...)...)
}

// Match the schema bind only. A column projection can also bind $10 and up.
var schemaBind = regexp.MustCompile(`\$1\b`)

// A lateral read preserves per-schema aggregates, limits, and UNION order.
// The outer sort uses the caller's schema order and each query's own row
// order. All names remain values, including names with quotes and dots.
func (r *Reader) catalogQuery(ctx context.Context, query, scope string, extra ...any) (*catalogRows, error) {
	var names any = scope
	if scope == "" {
		encoded, err := json.Marshal(r.schemasToRead())
		if err != nil {
			return nil, err
		}
		names = string(encoded)
		inner := schemaBind.ReplaceAllString(query, "ptah_scope.name")
		query = `SELECT ptah_scope.name, ptah_result.*
 FROM pg_catalog.json_array_elements_text($1::json) WITH ORDINALITY AS ptah_scope(name,position)
 CROSS JOIN LATERAL (
 SELECT row_number() OVER () AS ptah_order, ptah_row.*
 FROM (` + inner + `
 ) ptah_row
 ) ptah_result
 ORDER BY ptah_scope.position, ptah_result.ptah_order`
	}
	rows, err := r.db.QueryContext(ctx, query, append([]any{names}, extra...)...)
	if err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	return &catalogRows{Rows: rows, schema: scope, batch: scope == ""}, nil
}

func catalogTableKey(scope, schema, name string) string {
	if scope != "" {
		return name
	}
	return tableref.Canonical(schema, name)
}

func (r *Reader) orderGrants(grants []catalog.Grant) {
	if len(r.catalogScopes()) != 1 || len(r.schemas) <= 1 {
		return
	}
	positions := make(map[string]int, len(r.schemas))
	for i, name := range r.schemas {
		positions[name] = i
	}
	position := func(g catalog.Grant) int {
		if strings.EqualFold(g.ObjectType, "SCHEMA") {
			return positions[g.ObjectName]
		}
		return positions[cmp.Or(g.Schema, r.schema)]
	}
	slices.SortStableFunc(grants, func(a, b catalog.Grant) int { return cmp.Compare(position(a), position(b)) })
}
