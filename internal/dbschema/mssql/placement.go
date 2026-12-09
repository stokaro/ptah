package mssql

import (
	"context"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqlplacement"
	"ptah.run/internal/revisiontable"
)

// placementQuery reads the data space of every table and named index the
// read covers. A table is stored where its heap (index_id 0) or its
// clustered index (index_id 1) is, so the row of either is the table's. A
// clustered index that is not a key constraint's is declared as an index too,
// so its row is that index's as well. The partition column is the index
// column with partition ordinal 1; a filegroup has none.
const placementQuery = `
	SELECT s.name, t.name, i.index_id, COALESCE(i.name, N''), ds.name, COALESCE(c.name, N''),
		CASE WHEN i.is_primary_key = 1 OR i.is_unique_constraint = 1 THEN 1 ELSE 0 END
	FROM sys.indexes AS i
	JOIN sys.tables AS t ON t.object_id = i.object_id
	JOIN sys.schemas AS s ON s.schema_id = t.schema_id
	JOIN sys.data_spaces AS ds ON ds.data_space_id = i.data_space_id
	LEFT JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.partition_ordinal = 1
	LEFT JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
	WHERE t.is_ms_shipped = 0
	  AND i.is_hypothetical = 0
	  AND t.name NOT IN (` + revisiontable.DefaultSQLNames + `)
	  AND (` + schemaPredicatePlaceholder + `)
	ORDER BY s.name, t.name, i.index_id`

// recordPlacement gives each table and index the data space it is stored on
// where that is not PRIMARY, and claims that the read describes placement.
func (r *Reader) recordPlacement(ctx context.Context, schema *catalog.Database) error {
	claim, err := mssqlplacement.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)
	if err != nil {
		return err
	}
	if schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(claim); err != nil {
		return err
	}
	tables, indexes, err := r.readPlacement(ctx)
	if err != nil {
		return err
	}
	for i := range schema.Tables {
		table := &schema.Tables[i]
		placement, found := tables[catalogTableKey{schema: table.Schema, table: table.Name}]
		if !found {
			continue
		}
		if table.Facets, err = mssqlplacement.WithObserved(table.Facets, placement); err != nil {
			return fmt.Errorf("table %q: %w", table.Name, err)
		}
	}
	for i := range schema.Indexes {
		index := &schema.Indexes[i]
		placement, found := indexes[catalogObjectKey{table: catalogTableKey{schema: index.Schema, table: index.TableName}, name: index.Name}]
		if !found {
			continue
		}
		if index.Facets, err = mssqlplacement.WithObserved(index.Facets, placement); err != nil {
			return fmt.Errorf("index %q on table %q: %w", index.Name, index.TableName, err)
		}
	}
	return nil
}

// readPlacement returns the placement of each table and of each named index
// that is not a key constraint's, keyed as the catalog spells their schema. A
// clustered index gives its placement to its table and, when it is such an
// index, to itself: without the second, an index declared CLUSTERED with a
// placement reads as one on PRIMARY, and the next plan refuses to move it.
func (r *Reader) readPlacement(ctx context.Context) (map[catalogTableKey]mssqlplacement.Placement, map[catalogObjectKey]mssqlplacement.Placement, error) {
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(placementQuery), r.schemaArgs()...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	tables := make(map[catalogTableKey]mssqlplacement.Placement)
	indexes := make(map[catalogObjectKey]mssqlplacement.Placement)
	for rows.Next() {
		var (
			schemaName, tableName, indexName, dataSpace, column string
			indexID                                             int
			constraint                                          bool
		)
		if err := rows.Scan(&schemaName, &tableName, &indexID, &indexName, &dataSpace, &column, &constraint); err != nil {
			return nil, nil, err
		}
		table := catalogTableKey{schema: r.outputSchema(schemaName), table: tableName}
		placement := mssqlplacement.Placement{DataSpace: dataSpace, Column: column}
		if indexID <= 1 {
			tables[table] = placement
		}
		if indexID >= 1 && indexName != "" && !constraint {
			indexes[catalogObjectKey{table: table, name: indexName}] = placement
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return tables, indexes, nil
}
