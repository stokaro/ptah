package mssql

import (
	"context"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqlindex"
)

// An XML index that uses another XML index is secondary. Leave it in the
// unmodeled list. A clustered columnstore includes the whole row. Its
// physical index_columns are not a declared column list.
const specialIndexes = `
 SELECT s.name,t.name,idx.name,idx.type,ISNULL(c.name,''),ISNULL(idx.filter_definition,''),ISNULL(sp.tessellation_scheme,'')
 FROM sys.indexes AS idx
 JOIN sys.tables AS t ON t.object_id=idx.object_id
 JOIN sys.schemas AS s ON s.schema_id=t.schema_id
 LEFT JOIN sys.index_columns AS ic ON ic.object_id=idx.object_id AND ic.index_id=idx.index_id AND idx.type<>5
 LEFT JOIN sys.columns AS c ON c.object_id=ic.object_id AND c.column_id=ic.column_id
 LEFT JOIN sys.xml_indexes AS x ON x.object_id=idx.object_id AND x.index_id=idx.index_id
 LEFT JOIN sys.spatial_index_tessellations AS sp ON sp.object_id=idx.object_id AND sp.index_id=idx.index_id
 WHERE idx.type IN (3,4,5,6) AND idx.is_hypothetical=0 AND idx.name IS NOT NULL AND t.is_ms_shipped=0
 AND sp.bounding_box_xmin IS NULL
 AND x.using_xml_index_id IS NULL AND (idx.type<>3 OR x.secondary_type IS NULL)
 AND (idx.type=5 OR c.name IS NOT NULL) AND (` + schemaPredicatePlaceholder + `)
 ORDER BY s.name,t.name,idx.name,ic.index_column_id`

func (r *Reader) readSpecialIndexes(ctx context.Context, schema *catalog.Database) error {
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(specialIndexes), r.schemaArgs()...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var index *catalog.Index
	for rows.Next() {
		var owner, table, name, column, predicate, scheme string
		var kind int
		if err := rows.Scan(&owner, &table, &name, &kind, &column, &predicate, &scheme); err != nil {
			return err
		}
		owner = r.outputSchema(owner)
		if index == nil || index.Name != name || index.TableName != table || index.Schema != owner {
			method := map[int]string{3: "PRIMARY XML", 4: "SPATIAL", 5: mssqlindex.Columnstore, 6: mssqlindex.Secondary}[kind]
			if kind == 4 && scheme != "" {
				method += " " + scheme
			}
			schema.Indexes = append(schema.Indexes, catalog.Index{Schema: owner, TableName: table, Name: name, Method: method, Condition: predicate})
			index = &schema.Indexes[len(schema.Indexes)-1]
		}
		if column != "" {
			index.Columns = append(index.Columns, column)
			index.Parts = append(index.Parts, catalog.IndexPart{Name: column})
		}
	}
	return rows.Err()
}
func representedIndex(indexes []catalog.Index, object catalog.UnmodeledObject) bool {
	return slices.ContainsFunc(indexes, func(index catalog.Index) bool {
		return mssqlindex.Special(index.Method) && index.Schema == object.Schema && index.TableName == object.Table && index.TableName+"."+index.Name == object.Name
	})
}

const fullTextQuery = `
 SELECT fc.name,fc.is_default,ISNULL(s.name,''),ISNULL(tab.name,''),ISNULL(k.name,''),ISNULL(k.is_primary_key,0),ISNULL(col.name,''),
 ISNULL(fic.type_column_id,0),ISNULL(fic.statistical_semantics,0)
 FROM sys.fulltext_catalogs AS fc
 LEFT JOIN sys.fulltext_indexes AS ft ON ft.fulltext_catalog_id=fc.fulltext_catalog_id
 LEFT JOIN sys.tables AS tab ON tab.object_id=ft.object_id
 LEFT JOIN sys.schemas AS s ON s.schema_id=tab.schema_id
 LEFT JOIN sys.indexes AS k ON k.object_id=ft.object_id AND k.index_id=ft.unique_index_id
 LEFT JOIN sys.fulltext_index_columns AS fic ON fic.object_id=ft.object_id
 LEFT JOIN sys.columns AS col ON col.object_id=fic.object_id AND col.column_id=fic.column_id
 WHERE ft.object_id IS NULL OR (` + schemaPredicatePlaceholder + `)
 ORDER BY fc.name,s.name,tab.name,fic.column_id`

func (r *Reader) readFullText(ctx context.Context, schema *catalog.Database) error {
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(fullTextQuery), r.schemaArgs()...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var last string
	var index *schemaext.FullTextIndex
	var incomplete bool
	flush := func() {
		if index == nil {
			return
		}
		if incomplete {
			schema.UnmodeledObjects = append(schema.UnmodeledObjects, catalog.UnmodeledObject{Kind: "full-text index", Schema: index.Schema, Table: index.Table, Name: index.Table,
				Reason: "the full-text index uses a type column, statistical semantics or incomplete metadata"})
		} else {
			schema.FullTextIndexes = append(schema.FullTextIndexes, *index)
		}
	}
	for rows.Next() {
		var owner, table, name, key, column string
		var byDefault, primary bool
		var typed, semantic int
		if err := rows.Scan(&name, &byDefault, &owner, &table, &key, &primary, &column, &typed, &semantic); err != nil {
			return err
		}
		if name != last {
			schema.FullTextCatalogs = append(schema.FullTextCatalogs, schemaext.FullTextCatalog{Name: name, Default: byDefault})
			last = name
		}
		if table == "" {
			continue
		}
		owner = r.outputSchema(owner)
		if index == nil || index.Table != table || index.Schema != owner {
			flush()
			index = &schemaext.FullTextIndex{Schema: owner, Table: table, Key: key, Primary: primary, Catalog: name}
			incomplete = false
		}
		incomplete = incomplete || typed != 0 || semantic != 0 || strings.TrimSpace(column) == "" || key == ""
		index.Columns = append(index.Columns, column)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	flush()
	return nil
}
