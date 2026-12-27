package mssql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/revisiontable"
)

// recordViews reads the views into schema, those it holds no definition of
// among its unread views, and the column dependents
// ([Reader.readColumnDependents]), schema-bound views among them.
func (r *Reader) recordViews(ctx context.Context, schema *catalog.Database) error {
	read, err := r.readViews(ctx)
	if err != nil {
		return fmt.Errorf("sqlserver: read views: %w", err)
	}
	if err := r.readUnreadViewReads(ctx, read.unread); err != nil {
		return fmt.Errorf("sqlserver: read the columns of views with no definition: %w", err)
	}
	schema.Views, schema.UnreadViews = read.views, read.unread
	schema.UnmodeledObjects = append(schema.UnmodeledObjects, read.unnamed...)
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
// STATISTICS, the columns the WHERE of filtered statistics reads, an index of a
// kind the read only names ([Reader.readUnmodeledIndexes]), and views and
// functions created WITH SCHEMABINDING. Measured on SQL Server 2025, the
// server answers an ALTER COLUMN under any of them with Msg 5074 and Msg 4922,
// after the plan has started. Statistics the server creates for an index or on
// its own are left out: the index is read, and an automatic statistics object
// is dropped with the change.
//
// The table is filtered by the read's schemas. A view or function in another
// schema that binds a table read here is recorded, since it blocks the change
// all the same.
//
// sys.stats_columns lists the key columns of statistics and not the columns
// its filter reads. The server writes each column of filter_definition in
// brackets, so a column counts where its quoted name appears there; a
// bracketed name inside a string constant of the filter counts too, and only
// refuses a change the server would take.
//
// The columns of a view or function come from sys.dm_sql_referenced_entities,
// which a connection with VIEW DEFINITION on the module may call. The catalog
// view sys.sql_expression_dependencies holds the same rows, but only db_owner
// may read it by default: a migration run by a principal with CONTROL on the
// schema was refused with error 229. Measured on SQL Server 2025, the function
// answers no rows for a module whose definition the connection cannot read, so
// that module is left out and its change fails on the server as it would
// without this read. A module created WITH ENCRYPTION has no definition in
// sys.sql_modules, and the function answers its columns all the same, so an
// encrypted schema-bound view or function is recorded too.
//
// The function is given a name only for a schema-bound module. A WHERE or JOIN
// filter does not keep the server from calling it for every module, and on a
// view whose columns are gone (a view without SCHEMABINDING over a dropped
// column) the call fails with Msg 207 and 2020 and takes the whole read with
// it. Given NULL, the function returns no rows.
func (r *Reader) readColumnDependents(ctx context.Context) ([]catalog.ColumnDependent, error) {
	tables := `
		JOIN sys.schemas AS s ON s.schema_id = t.schema_id
		WHERE t.is_ms_shipped = 0
		  AND t.name NOT IN (` + revisiontable.DefaultSQLNames + `)
		  AND (` + schemaPredicatePlaceholder + `)`
	query := `
		SELECT s.name, t.name, N'` + string(catalog.ColumnDependentStatistics) + `', st.name, c.name, sc.stats_column_id
		FROM sys.stats AS st
		JOIN sys.stats_columns AS sc ON sc.object_id = st.object_id AND sc.stats_id = st.stats_id
		JOIN sys.columns AS c ON c.object_id = sc.object_id AND c.column_id = sc.column_id
		JOIN sys.tables AS t ON t.object_id = st.object_id` + tables + `
		  AND st.user_created = 1
		UNION ALL
		SELECT s.name, t.name, N'` + string(catalog.ColumnDependentStatisticsFilter) + `', st.name, c.name, c.column_id
		FROM sys.stats AS st
		JOIN sys.columns AS c ON c.object_id = st.object_id AND CHARINDEX(QUOTENAME(c.name), st.filter_definition) > 0
		JOIN sys.tables AS t ON t.object_id = st.object_id` + tables + `
		  AND st.user_created = 1
		  AND st.has_filter = 1
		UNION ALL
		SELECT s.name, t.name, N'` + string(catalog.ColumnDependentIndex) + `', i.name, c.name, ic.index_column_id
		FROM sys.indexes AS i
		JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
		JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
		JOIN sys.tables AS t ON t.object_id = i.object_id` + tables + `
		  AND i.type NOT IN (0, ` + modeledIndexTypes + `)
		  AND i.is_hypothetical = 0
		  AND i.name IS NOT NULL
		UNION ALL
		SELECT s.name, t.name,
			CASE WHEN o.type = 'V' THEN N'` + string(catalog.ColumnDependentSchemaBoundView) + `'
				ELSE N'` + string(catalog.ColumnDependentSchemaBoundFunction) + `' END,
			os.name + N'.' + o.name, c.name, c.column_id
		FROM sys.objects AS o
		JOIN sys.schemas AS os ON os.schema_id = o.schema_id
		JOIN sys.sql_modules AS m ON m.object_id = o.object_id
		CROSS APPLY sys.dm_sql_referenced_entities(
			CASE WHEN m.is_schema_bound = 1
				THEN QUOTENAME(os.name) + N'.' + QUOTENAME(o.name) END,
			N'OBJECT') AS d
		JOIN sys.tables AS t ON t.object_id = d.referenced_id
		JOIN sys.columns AS c ON c.object_id = t.object_id AND c.column_id = d.referenced_minor_id` + tables + `
		  AND o.type IN ('V', 'FN', 'IF', 'TF')
		  AND d.referenced_minor_id > 0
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

// readUnreadViewReads records, for each encrypted view among unread, the
// table columns it reads ([catalog.UnreadView.Reads]), from
// sys.dm_sql_referenced_entities. Measured on SQL Server 2025, the function
// answers the columns of a view created WITH ENCRYPTION, whose definition no
// grant makes readable.
//
// ReadsKnown is set only where every object the answer names is a table of
// this database, since only a table's columns are what a drop removes. Each of
// these answers leaves it false, and the read goes on:
//
//   - no row at all. An empty answer cannot tell a view that reads no table,
//     such as one that selects only constants, from one whose records the
//     connection cannot see: a connection that lacks VIEW DEFINITION on the
//     view is answered no row and no error. So it is unknown, and a view that
//     truly reads no table is reported as one the rule cannot judge.
//     HAS_PERMS_BY_NAME cannot tell the two apart in advance: it answered 0
//     for a db_ddladmin member that the function answered in full.
//   - an object that is not a table: a synonym, answered with no columns, or
//     another view, answered with its own columns rather than its table's.
//   - a call the server refuses, as it refuses one on a view whose column is
//     gone from its table (Msg 207).
//
// A view the connection lacks VIEW DEFINITION on and that is not encrypted is
// not asked: the function answers it no rows either.
func (r *Reader) readUnreadViewReads(ctx context.Context, unread []catalog.UnreadView) error {
	for i := range unread {
		if unread[i].Reason != encryptedViewReason {
			continue
		}
		reads, known, err := r.queryUnreadViewReads(ctx, quoteName(unread[i].Schema)+"."+quoteName(unread[i].Name))
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		unread[i].Reads, unread[i].ReadsKnown = reads, known
	}
	return nil
}

// queryUnreadViewReads answers the table columns the view named reads, and
// whether that answer is the whole of what it reads, as
// [Reader.readUnreadViewReads] decides it.
func (r *Reader) queryUnreadViewReads(ctx context.Context, view string) ([]catalog.UnreadViewRead, bool, error) {
	const query = `
		SELECT d.referenced_minor_id, rs.name, t.name, c.name
		FROM sys.dm_sql_referenced_entities(@p1, N'OBJECT') AS d
		LEFT JOIN sys.tables AS t ON t.object_id = d.referenced_id
		LEFT JOIN sys.schemas AS rs ON rs.schema_id = t.schema_id
		LEFT JOIN sys.columns AS c ON c.object_id = t.object_id AND c.column_id = d.referenced_minor_id
		ORDER BY rs.name, t.name, c.column_id`
	rows, err := r.db.QueryContext(ctx, query, view)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var reads []catalog.UnreadViewRead
	answered, onlyTables := false, true
	for rows.Next() {
		var minor int
		var schemaName, table, column sql.NullString
		if err := rows.Scan(&minor, &schemaName, &table, &column); err != nil {
			return nil, false, err
		}
		answered = true
		switch {
		case !table.Valid || (minor > 0 && !column.Valid):
			onlyTables = false
		case minor > 0:
			reads = append(reads, catalog.UnreadViewRead{
				Schema: r.outputSchema(schemaName.String), Table: table.String, Column: column.String,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if !answered || !onlyTables {
		return nil, false, nil
	}
	return reads, true, nil
}

// quoteName brackets one SQL Server name, as QUOTENAME does.
func quoteName(name string) string {
	return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
}
