package oracle

import (
	"context"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/internal/readscope"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/viewcolumns"
)

// viewColumnQuery reads the columns of each view and each materialized view.
// USER_GENERATED leaves out the ones Oracle adds, such as SYS_NC_ROWINFO$ of an
// object view and M_ROW$$ of a materialized view, and keeps one the author made
// INVISIBLE.
const viewColumnQuery = `
SELECT vc.table_name, vc.column_name
FROM all_tab_cols vc
WHERE vc.owner = :1
  AND vc.user_generated = 'YES'
  AND EXISTS (
        SELECT 1 FROM all_objects o
        WHERE o.owner = vc.owner AND o.object_name = vc.table_name AND o.object_type IN ('VIEW', 'MATERIALIZED VIEW'))
ORDER BY vc.table_name, vc.internal_column_id`

// nameViewColumns writes the column names of each view and materialized view of
// schema into its query ([withColumnNames]). A view whose names cannot be
// written there keeps the query as the server stores it, and is recorded.
func (r *Reader) nameViewColumns(ctx context.Context, schema *catalog.Database) error {
	if len(schema.Views) == 0 && len(schema.MatViews) == 0 {
		return nil
	}
	columns, err := r.readViewColumns(ctx)
	if err != nil {
		return err
	}
	var unnamed []catalog.UnmodeledObject
	for i := range schema.Views {
		view := &schema.Views[i]
		if view.Body, err = withColumnNames(view.Body, columns[view.Name]); err != nil {
			unnamed = append(unnamed, unnamedColumns("view", "view", view.Name, err))
		}
	}
	for i := range schema.MatViews {
		view := &schema.MatViews[i]
		if view.Body, err = withColumnNames(view.Body, columns[view.Name]); err != nil {
			unnamed = append(unnamed, unnamedColumns("materialized view", "materialized_view", view.Name, err))
		}
	}
	if !readscope.IsAuthored(ctx) {
		schema.UnmodeledObjects = append(schema.UnmodeledObjects, unnamed...)
	}
	return nil
}

// readViewColumns maps each view and materialized view to its columns, in
// order.
func (r *Reader) readViewColumns(ctx context.Context) (map[string][]string, error) {
	rows, err := r.db.QueryContext(ctx, viewColumnQuery, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns := make(map[string][]string)
	for rows.Next() {
		var view, column string
		if err := rows.Scan(&view, &column); err != nil {
			return nil, err
		}
		columns[view] = append(columns[view], column)
	}
	return columns, rows.Err()
}

// withColumnNames returns the query of a view with the names the view's columns
// have. The catalog keeps the query alone: `CREATE VIEW v (x) AS SELECT id FROM
// t` is `SELECT id FROM t` in ALL_VIEWS, and x is in ALL_TAB_COLS. Written from
// that text, the view has other columns, or the server refuses it where an
// expression has no name. The names go into the query as aliases, which is what
// the SQL parser makes of a declared column list.
//
// A query that gives its columns the same names itself is returned as it is. A
// query the names cannot be written into is too, and err says why. columns is
// what the catalog holds of the view, and empty where it holds nothing.
func withColumnNames(query string, columns []string) (string, error) {
	if len(columns) == 0 {
		return query, nil
	}
	start, end, err := viewcolumns.FirstQuery(query, platform.Oracle)
	if err != nil {
		return query, err
	}
	first := query[start:end]
	own, err := viewcolumns.OwnNames(first, platform.Oracle)
	if err != nil {
		return query, err
	}
	stored := make([]string, len(own))
	for position, name := range own {
		stored[position] = strings.ToUpper(name)
		if strings.HasPrefix(name, `"`) {
			stored[position] = sqlident.UnquoteDoubleQuoted(name)
		}
	}
	if slices.Equal(stored, columns) {
		return query, nil
	}
	names := make([]string, len(columns))
	for position, column := range columns {
		names[position] = sqlident.ModelIdent(platform.Oracle, sqlident.CatalogName(platform.Oracle, column))
	}
	aliased, err := viewcolumns.WithAliases(first, platform.Oracle, names)
	if err != nil {
		return query, err
	}
	return query[:start] + aliased + query[end:], nil
}

// unnamedColumns records a view whose column names could not be written into
// its query, for the reason err gives. noun names the kind of the view in prose,
// and kind is the word a selection uses for it.
func unnamedColumns(noun, kind, name string, err error) catalog.UnmodeledObject {
	return catalog.UnmodeledObject{Kind: noun + " column list", Name: name, PropertyOf: kind, Reason: "Ptah cannot write the column names of the " + noun +
		" into its query (" + err.Error() + "), so no comparison sees them, and SQL written from this read creates the " + noun + " without them"}
}
