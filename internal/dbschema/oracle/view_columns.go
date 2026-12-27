package oracle

import (
	"context"
	"regexp"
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
		if view.Body, err = withColumnNames(view.Body, columns[view.Name], givenToView); err != nil {
			unnamed = append(unnamed, unnamedColumns("view", "view", view.Name, err))
		}
	}
	for i := range schema.MatViews {
		view := &schema.MatViews[i]
		if view.Body, err = withColumnNames(view.Body, columns[view.Name], givenToMaterializedView); err != nil {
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
// The query is returned as it is where nothing proves that it gives its columns
// other names, which given decides for each column. A name written where the
// author wrote none makes every plan replace the view. A query whose select list
// cannot be read proves nothing, such as one with a star, which the server
// keeps in a materialized view. Where the names are others and cannot be written
// into the query, err says why. columns is what the catalog holds of the view,
// and empty where it holds nothing.
func withColumnNames(query string, columns []string, given func(item viewcolumns.Column, held string, position int) bool) (string, error) {
	if len(columns) == 0 {
		return query, nil
	}
	start, end, err := viewcolumns.FirstQuery(query, platform.Oracle)
	if err != nil {
		return query, nil
	}
	first := query[start:end]
	items, err := viewcolumns.Columns(first, platform.Oracle)
	if err != nil || len(items) != len(columns) {
		return query, nil
	}
	names := make([]string, len(columns))
	renamed := false
	for position, column := range columns {
		names[position] = sqlident.ModelIdent(platform.Oracle, sqlident.CatalogName(platform.Oracle, column))
		renamed = renamed || given(items[position], column, position)
	}
	if !renamed {
		return query, nil
	}
	aliased, err := viewcolumns.WithAliases(first, platform.Oracle, names)
	if err != nil {
		return query, err
	}
	return query[:start] + aliased + query[end:], nil
}

// givenToView reports that held, the name of a view's column, is not the one
// the query gives it, so it comes from the column list of the statement. A view
// takes a name from no other place: Oracle refuses one whose query leaves a
// column without a name. Where the text of item does not say which of its words
// is the name, held is the list's only where it is none of them.
func givenToView(item viewcolumns.Column, held string, _ int) bool {
	switch {
	case item.Unnamed:
		return true
	case item.Name != "":
		return !sqlident.SameName(platform.Oracle, item.Name, held)
	default:
		return !oneOf(item.Words, held)
	}
}

// givenToMaterializedView is [givenToView] for a materialized view, where Oracle
// names an expression without an alias itself. A name with a character no bare
// name has, such as COUNT(*), is taken for one Oracle chose.
func givenToMaterializedView(item viewcolumns.Column, held string, position int) bool {
	if item.Name != "" {
		return !sqlident.SameName(platform.Oracle, item.Name, held)
	}
	return bareColumnName.MatchString(held) && !chosenByServer(held, item.Text, position) && (item.Unnamed || !oneOf(item.Words, held))
}

// oneOf reports that held is the stored name of one of words.
func oneOf(words []string, held string) bool {
	return slices.ContainsFunc(words, func(word string) bool { return sqlident.SameName(platform.Oracle, word, held) })
}

// bareColumnName matches a stored name that a statement can write without
// quotes.
var bareColumnName = regexp.MustCompile(`^\p{L}[\p{L}\p{N}_$#]*$`)

// chosenByServer reports the name Oracle gives the column of an expression at
// position. Measured on 23.26.4, it is the first 30 bytes of the text in upper
// case and without white space, as NVL(B,'X') for `NVL(b, 'x')`, and COL$3 for
// the third item where the text has a double quote in it.
func chosenByServer(held, expression string, position int) bool {
	const kept = 30
	start := strings.ToValidUTF8(expression[:min(len(expression), kept)], "")
	return strings.EqualFold(held, strings.Join(strings.Fields(start), "")) || held == "COL$"+strconv.Itoa(position+1)
}

// unnamedColumns records a view whose column names could not be written into
// its query, for the reason err gives. noun names the kind of the view in prose,
// and kind is the word a selection uses for it.
func unnamedColumns(noun, kind, name string, err error) catalog.UnmodeledObject {
	return catalog.UnmodeledObject{Kind: noun + " column list", Name: name, PropertyOf: kind, Reason: "Ptah cannot write the column names of the " + noun +
		" into its query (" + err.Error() + "), so no comparison sees them, and SQL written from this read creates the " + noun + " without them"}
}
