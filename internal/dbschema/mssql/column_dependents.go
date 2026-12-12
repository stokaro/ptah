package mssql

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/internal/revisiontable"
)

// recordViews reads the views into schema, and the column dependents
// ([Reader.readColumnDependents]), schema-bound views among them.
func (r *Reader) recordViews(ctx context.Context, schema *catalog.Database) error {
	views, err := r.readViews(ctx)
	if err != nil {
		return fmt.Errorf("sqlserver: read views: %w", err)
	}
	schema.Views = views
	dependents, err := r.readColumnDependents(ctx)
	if err != nil {
		return fmt.Errorf("sqlserver: read column dependents: %w", err)
	}
	schema.ColumnDependents = dependents
	return nil
}

// readColumnDependents reads the objects that read columns of a table and
// stand in the way of an ALTER COLUMN of them, where nothing else in the read
// records it ([catalog.ColumnDependent]): statistics made with CREATE
// STATISTICS, and views created WITH SCHEMABINDING. Measured on SQL Server
// 2025, the server answers an ALTER COLUMN under either with Msg 5074 and Msg
// 4922, after the plan has started. Statistics the server creates for an
// index or on its own are left out: the index is read, and an automatic
// statistics object is dropped with the change.
//
// The table is filtered by the read's schemas. A view in another schema that
// binds a table read here is recorded, since it blocks the change all the
// same.
func (r *Reader) readColumnDependents(ctx context.Context) ([]catalog.ColumnDependent, error) {
	query := `
		SELECT s.name, t.name, N'statistics', st.name, c.name, sc.stats_column_id
		FROM sys.stats AS st
		JOIN sys.stats_columns AS sc ON sc.object_id = st.object_id AND sc.stats_id = st.stats_id
		JOIN sys.columns AS c ON c.object_id = sc.object_id AND c.column_id = sc.column_id
		JOIN sys.tables AS t ON t.object_id = st.object_id
		JOIN sys.schemas AS s ON s.schema_id = t.schema_id
		WHERE st.user_created = 1
		  AND t.is_ms_shipped = 0
		  AND t.name NOT IN (` + revisiontable.DefaultSQLNames + `)
		  AND (` + schemaPredicatePlaceholder + `)
		UNION ALL
		SELECT s.name, t.name, N'schema-bound view', vs.name + N'.' + v.name, c.name, c.column_id
		FROM sys.sql_expression_dependencies AS d
		JOIN sys.views AS v ON v.object_id = d.referencing_id
		JOIN sys.schemas AS vs ON vs.schema_id = v.schema_id
		JOIN sys.tables AS t ON t.object_id = d.referenced_id
		JOIN sys.schemas AS s ON s.schema_id = t.schema_id
		JOIN sys.columns AS c ON c.object_id = d.referenced_id AND c.column_id = d.referenced_minor_id
		WHERE d.is_schema_bound_reference = 1
		  AND d.referenced_minor_id > 0
		  AND t.is_ms_shipped = 0
		  AND t.name NOT IN (` + revisiontable.DefaultSQLNames + `)
		  AND (` + schemaPredicatePlaceholder + `)
		ORDER BY 1, 2, 3, 4, 6`
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(query), r.schemaArgs()...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var dependents []catalog.ColumnDependent
	for rows.Next() {
		var schema, table, kind, name, column string
		var position int
		if err := rows.Scan(&schema, &table, &kind, &name, &column, &position); err != nil {
			return nil, err
		}
		schema = r.outputSchema(schema)
		last := len(dependents) - 1
		if last >= 0 && dependents[last].Schema == schema && dependents[last].Table == table &&
			string(dependents[last].Kind) == kind && dependents[last].Name == name {
			dependents[last].Columns = append(dependents[last].Columns, column)
			continue
		}
		dependents = append(dependents, catalog.ColumnDependent{
			Schema: schema, Table: table, Kind: catalog.ColumnDependentKind(kind), Name: name, Columns: []string{column},
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return dependents, nil
}
