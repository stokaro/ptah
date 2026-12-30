package schemadiff

import (
	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// appendSQLServerIdentifiers asks the catalog about names that may occur
// only in a local declaration. A full-text index can refer to an existing
// key and catalog without declaring either one in the schema file.
func appendSQLServerIdentifiers(names []string, desired *schemamodel.Database, db *catalog.Database) []string {
	period := func(mode *schemaext.TableMode) {
		if mode != nil && mode.Period != nil {
			p := mode.Period
			names = append(names, p.Start, p.End, p.HistorySchema, p.HistoryTable)
		}
	}
	objects := func(indexes []schemaext.FullTextIndex, catalogs []schemaext.FullTextCatalog, types []schemaext.SQLServerType) {
		for _, i := range indexes {
			names = append(names, i.Schema, i.Table, i.Catalog, i.Key)
			names = append(names, i.Columns...)
		}
		for _, c := range catalogs {
			names = append(names, c.Name)
		}
		for _, typ := range types {
			names = append(names, typ.Schema, typ.Name)
			names = append(names, typ.PrimaryKey...)
			for _, column := range typ.Columns {
				names = append(names, column.Name)
				if ref, ok := tableref.Parse(column.Type); ok && ref.Qualified {
					names = append(names, ref.Schema, ref.Name)
				}
			}
		}
	}
	if desired != nil {
		objects(desired.FullTextIndexes, desired.FullTextCatalogs, desired.DefinedTypes)
		for _, table := range desired.Tables {
			period(table.Mode)
		}
	}
	if db != nil {
		objects(db.FullTextIndexes, db.FullTextCatalogs, db.DefinedTypes)
		for _, table := range db.Tables {
			period(table.Mode)
		}
		for _, unread := range db.UnmodeledObjects {
			if unread.Kind == "type" {
				names = append(names, unread.Schema, unread.Name)
			}
		}
	}
	return names
}
