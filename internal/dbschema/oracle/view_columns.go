package oracle

import (
	"context"
	"slices"
	"strconv"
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
		if view.Body, err = withColumnNames(view.Body, columns[view.Name], viewColumnNames); err != nil {
			unnamed = append(unnamed, unnamedColumns("view", "view", view.Name, err))
		}
	}
	for i := range schema.MatViews {
		view := &schema.MatViews[i]
		if view.Body, err = withColumnNames(view.Body, columns[view.Name], materializedViewColumnNames); err != nil {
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
// what the catalog holds of the view, and empty where it holds nothing, and own
// gives the names the first query of the view has for them.
func withColumnNames(query string, columns []string, own func(first string, columns []string) ([]string, error)) (string, error) {
	if len(columns) == 0 {
		return query, nil
	}
	start, end, err := viewcolumns.FirstQuery(query, platform.Oracle)
	if err != nil {
		return query, err
	}
	first := query[start:end]
	named, err := own(first, columns)
	if err != nil {
		return query, err
	}
	if slices.Equal(named, columns) {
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

// viewColumnNames are the names the first query of a view gives its columns, as
// the catalog stores them, and empty for an expression that has none. columns
// are the names the view holds, which decide between the steps of a path into
// a document.
func viewColumnNames(first string, columns []string) ([]string, error) {
	items, err := viewcolumns.Columns(first, platform.Oracle)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(items))
	for position, item := range items {
		names[position] = sqlident.StoredName(platform.Oracle, item.Name)
		if position < len(columns) && slices.ContainsFunc(item.Steps, func(step string) bool {
			return sqlident.StoredName(platform.Oracle, step) == columns[position]
		}) {
			names[position] = columns[position]
		}
	}
	return names, nil
}

// materializedViewColumnNames is [viewColumnNames] for a materialized view,
// where Oracle names an expression without an alias itself, which it refuses in
// a view. Such an expression has the name the view holds where Oracle chose it.
func materializedViewColumnNames(first string, columns []string) ([]string, error) {
	names, err := viewColumnNames(first, columns)
	if err != nil || len(names) != len(columns) {
		return names, err
	}
	items, err := viewcolumns.Columns(first, platform.Oracle)
	if err != nil {
		return nil, err
	}
	for position, name := range names {
		if name == "" && serverColumnName(columns[position], items[position].Text, position) {
			names[position] = columns[position]
		}
	}
	return names, nil
}

// serverColumnName reports the name Oracle gives the column of an expression at
// position. Measured on 23.26.4, it is the first 30 characters of the text in
// upper case and without white space, as NVL(B,'X') for `NVL(b, 'x')`, and
// COL$3 for the third item where the text has a double quote in it.
func serverColumnName(column, expression string, position int) bool {
	const kept = 30
	start := []rune(expression)
	start = start[:min(len(start), kept)]
	return column == strings.ToUpper(strings.Join(strings.Fields(string(start)), "")) || column == "COL$"+strconv.Itoa(position+1)
}

// unnamedColumns records a view whose column names could not be written into
// its query, for the reason err gives. noun names the kind of the view in prose,
// and kind is the word a selection uses for it.
func unnamedColumns(noun, kind, name string, err error) catalog.UnmodeledObject {
	return catalog.UnmodeledObject{Kind: noun + " column list", Name: name, PropertyOf: kind, Reason: "Ptah cannot write the column names of the " + noun +
		" into its query (" + err.Error() + "), so no comparison sees them, and SQL written from this read creates the " + noun + " without them"}
}
