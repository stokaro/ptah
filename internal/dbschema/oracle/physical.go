package oracle

import (
	"context"
	"database/sql"
	"fmt"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/internal/oraclephysical"
)

// tablePhysicalQuery and indexPhysicalQuery read the PCTFREE and INITRANS
// every table and index of the schema holds. They are queries of their own
// rather than columns of tableQuery and indexQuery, so a read of a table or an
// index does not depend on them. An index is named in its schema, so its name
// alone keys it. A partitioned table or index keeps the values on its
// partitions and lists NULL here. An index-organized table keeps them on its
// index and a vector index on its tables, and each lists 0, which INITRANS
// never is (measured on 23.26.4). None of them gets a value.
const (
	tablePhysicalQuery = `
SELECT pt.table_name, pt.pct_free, pt.ini_trans
FROM all_tables pt
WHERE pt.owner = :1`
	indexPhysicalQuery = `
SELECT px.index_name, px.pct_free, px.ini_trans
FROM all_indexes px
WHERE px.owner = :1`
)

// readPhysicalAttributes gives each table and index the physical attributes
// it holds where they differ from the server's defaults, and claims that the
// read describes them, so an object without a value holds the defaults.
func (r *Reader) readPhysicalAttributes(ctx context.Context, schema *catalog.Database) error {
	claim, err := oraclephysical.Coverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)
	if err != nil {
		return err
	}
	if schema.FeatureCoverage, err = schema.FeatureCoverage.Combine(claim); err != nil {
		return err
	}
	tables, err := r.physicalAttributes(ctx, tablePhysicalQuery)
	if err != nil {
		return fmt.Errorf("tables: %w", err)
	}
	for i := range schema.Tables {
		table := &schema.Tables[i]
		attributes, found := tables[table.Name]
		if !found {
			continue
		}
		if table.Facets, err = oraclephysical.WithObserved(table.Facets, objectidentity.KindTable, attributes); err != nil {
			return fmt.Errorf("table %q: %w", table.Name, err)
		}
	}
	indexes, err := r.physicalAttributes(ctx, indexPhysicalQuery)
	if err != nil {
		return fmt.Errorf("indexes: %w", err)
	}
	for i := range schema.Indexes {
		index := &schema.Indexes[i]
		attributes, found := indexes[index.Name]
		if !found {
			continue
		}
		if index.Facets, err = oraclephysical.WithObserved(index.Facets, objectidentity.KindIndex, attributes); err != nil {
			return fmt.Errorf("index %q on table %q: %w", index.Name, index.TableName, err)
		}
	}
	return nil
}

// physicalAttributes runs one of the queries above and returns the values of
// each object that holds both, by name.
func (r *Reader) physicalAttributes(ctx context.Context, query string) (map[string]oraclephysical.Attributes, error) {
	rows, err := r.db.QueryContext(ctx, query, r.schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	held := make(map[string]oraclephysical.Attributes)
	for rows.Next() {
		var name string
		var pctFree, iniTrans sql.NullInt64
		if err := rows.Scan(&name, &pctFree, &iniTrans); err != nil {
			return nil, err
		}
		if pctFree.Valid && iniTrans.Int64 > 0 {
			held[name] = oraclephysical.Attributes{PctFree: int(pctFree.Int64), IniTrans: int(iniTrans.Int64)}
		}
	}
	return held, rows.Err()
}
