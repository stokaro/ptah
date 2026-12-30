package clickhouse

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/internal/chlambda"
	"ptah.run/internal/readscope"
)

func (r *Reader) readLambdas(ctx context.Context, schema *catalog.Database) error {
	if !readscope.Needs(ctx, readscope.Routines) {
		return nil
	}
	rows, err := r.db.QueryContext(ctx, "SELECT name, create_query FROM system.functions WHERE origin = 'SQLUserDefined' ORDER BY name")
	if err != nil {
		if isAccessDenied(err) && !readscope.IsSnapshot(ctx) {
			schema.NotDescribed = schema.NotDescribed.With(coverage.Refused(coverage.Routine))
			return nil
		}
		return fmt.Errorf("clickhouse: read SQL functions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, query string
		if err := rows.Scan(&name, &query); err != nil {
			return err
		}
		body, err := chlambda.FromCatalog(name, query)
		if err != nil {
			return fmt.Errorf("clickhouse: read SQL function %q: %w", name, err)
		}
		schema.Functions = append(schema.Functions, catalog.Function{Name: name, Body: body})
	}
	return rows.Err()
}
