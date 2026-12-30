package mssql

import (
	"context"
	"database/sql"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
)

// Read definitions and their primary keys in one pass. CLR types and
// constraints outside this grammar cannot be recreated from a base type.
const typeQuery = `
 SELECT s.name,typ.name,typ.is_table_type,ISNULL(tt.is_memory_optimized,0),
 ISNULL(c.name,''),ISNULL(base.name,''),CASE WHEN base.is_user_defined=1 THEN SCHEMA_NAME(base.schema_id) END,
 COALESCE(c.max_length,typ.max_length),COALESCE(c.precision,typ.precision),COALESCE(c.scale,typ.scale),
 COALESCE(c.is_nullable,typ.is_nullable),ISNULL(ic.key_ordinal,0),
 CASE WHEN typ.is_assembly_type=1 OR c.is_computed=1 OR c.is_identity=1 OR c.default_object_id<>0
 OR ic.is_descending_key=1 OR (pk.type=2 AND tt.is_memory_optimized=0)
 OR EXISTS(SELECT 1 FROM sys.indexes AS ix WHERE ix.object_id=tt.type_table_object_id AND ix.index_id>0 AND ix.is_primary_key=0)
 OR EXISTS(SELECT 1 FROM sys.check_constraints AS ck WHERE ck.parent_object_id=tt.type_table_object_id)
 THEN 1 ELSE 0 END
 FROM sys.types AS typ
 JOIN sys.schemas AS s ON s.schema_id=typ.schema_id
 LEFT JOIN sys.table_types AS tt ON tt.user_type_id=typ.user_type_id
 LEFT JOIN sys.columns AS c ON c.object_id=tt.type_table_object_id
 LEFT JOIN sys.types AS base ON base.user_type_id=COALESCE(c.user_type_id,typ.system_type_id)
 LEFT JOIN sys.indexes AS pk ON pk.object_id=c.object_id AND pk.is_primary_key=1
 LEFT JOIN sys.index_columns AS ic ON ic.object_id=c.object_id AND ic.index_id=pk.index_id AND ic.column_id=c.column_id
 WHERE typ.is_user_defined=1 AND (` + schemaPredicatePlaceholder + `)
 ORDER BY s.name,typ.name,c.column_id`

func (r *Reader) recordUserTypes(ctx context.Context, schema *catalog.Database) error {
	rows, err := r.db.QueryContext(ctx, r.queryWithSchemaPredicate(typeQuery), r.schemaArgs()...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var held *schemaext.SQLServerType
	var missing []catalog.UnmodeledObject
	var incomplete bool
	flush := func() {
		if held == nil {
			return
		}
		if incomplete {
			missing = append(missing, catalog.UnmodeledObject{Kind: "type", Schema: held.Schema, Name: held.Name, Reason: "the user-defined type uses a CLR base or unsupported column, index or constraint"})
		} else {
			schema.DefinedTypes = append(schema.DefinedTypes, *held)
		}
	}
	for rows.Next() {
		var owner, name, column, base string
		var table, memory, nullable, unsupported bool
		var baseOwner sql.NullString
		var length, precision, scale, ordinal int
		if err := rows.Scan(&owner, &name, &table, &memory, &column, &base, &baseOwner, &length, &precision, &scale, &nullable, &ordinal, &unsupported); err != nil {
			return err
		}
		owner = r.outputSchema(owner)
		if held == nil || held.Name != name || held.Schema != owner {
			flush()
			held = &schemaext.SQLServerType{Schema: owner, Name: name, MemoryOptimized: memory}
			incomplete = false
		}
		incomplete = incomplete || unsupported || base == "" || table && column == ""
		var typ catalog.Column
		recordColumnType(&typ, baseOwner, base, length, precision, scale)
		if !table {
			held.Base = typ.ColumnType
			held.Nullable = nullable
			continue
		}
		held.Columns = append(held.Columns, schemaext.TypeColumn{Name: column, Type: typ.ColumnType, Nullable: nullable})
		if ordinal > 0 {
			for len(held.PrimaryKey) < ordinal {
				held.PrimaryKey = append(held.PrimaryKey, "")
			}
			held.PrimaryKey[ordinal-1] = column
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	flush()
	schema.UnmodeledObjects = append(schema.UnmodeledObjects, missing...)
	return r.refuseSnapshotWithout(ctx, schema, missing)
}
