package mssql

import (
	"context"
	"fmt"
	"strings"

	"ptah.run/catalog"
	"ptah.run/internal/tableref"
)

// referencingSchemaPlaceholder stands for the predicate on the schema of the
// referencing table in [Reader.readForeignKeysFromOutside].
const referencingSchemaPlaceholder = "/* ptah:referencing-schema-predicate */"

// recordForeignKeysFromOutside reads into schema, among its removal
// blockers, each foreign key in a schema the read leaves out that references
// a table the read covers ([Reader.readForeignKeysFromOutside]).
func (r *Reader) recordForeignKeysFromOutside(ctx context.Context, schema *catalog.Database) error {
	blockers, err := r.readForeignKeysFromOutside(ctx)
	if err != nil {
		return fmt.Errorf("sqlserver: read foreign keys from schemas outside the read: %w", err)
	}
	schema.RemovalBlockers = append(schema.RemovalBlockers, blockers...)
	return nil
}

// readForeignKeysFromOutside reads each foreign key whose table lives in a
// schema the read leaves out and that references a table of a schema it
// covers, as a [catalog.RemovalBlocker] of kind [catalog.RemovalBlockerForeignKey] on
// the referenced table: its name qualified by its schema, the referenced
// columns in key order, and the key or unique index it binds to
// (sys.foreign_keys.key_index_id). The comparison never sees such a key, so a plan that
// drops the key it references, or its table, would run until the server
// refuses: measured on SQL Server 2025, ALTER TABLE dbo.u DROP CONSTRAINT
// under a foreign key of s2.c fails with error 3725, and DROP TABLE dbo.u
// with error 3726 (stokaro/ptah#7409). sys.foreign_keys lists every foreign
// key of the database, whatever schema it lives in, so the read answers it
// with the narrow scope. A read of every schema leaves nothing out and reads
// none.
func (r *Reader) readForeignKeysFromOutside(ctx context.Context) ([]catalog.RemovalBlocker, error) {
	if len(r.schemas) == 0 {
		return nil, nil
	}
	query := `
		SELECT s.name, rt.name, ps.name, fk.name, ki.name, rc.name, fkc.constraint_column_id
		FROM sys.foreign_keys AS fk
		JOIN sys.indexes AS ki ON ki.object_id = fk.referenced_object_id AND ki.index_id = fk.key_index_id
		JOIN sys.tables AS pt ON pt.object_id = fk.parent_object_id
		JOIN sys.schemas AS ps ON ps.schema_id = pt.schema_id
		JOIN sys.foreign_key_columns AS fkc ON fkc.constraint_object_id = fk.object_id
		JOIN sys.tables AS rt ON rt.object_id = fkc.referenced_object_id
		JOIN sys.schemas AS s ON s.schema_id = rt.schema_id
		JOIN sys.columns AS rc ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id
		WHERE (` + schemaPredicatePlaceholder + `)
		  AND NOT (` + referencingSchemaPlaceholder + `)
		ORDER BY s.name, rt.name, ps.name, fk.name, fkc.constraint_column_id`
	query = strings.ReplaceAll(r.queryWithSchemaPredicate(query), referencingSchemaPlaceholder, r.schemaPredicate("ps.name"))
	rows, err := r.db.QueryContext(ctx, query, r.schemaArgs()...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var blockers []catalog.RemovalBlocker
	for rows.Next() {
		var schemaName, tableName, keySchema, keyName, boundKey, column string
		var ordinal int
		if err := rows.Scan(&schemaName, &tableName, &keySchema, &keyName, &boundKey, &column, &ordinal); err != nil {
			return nil, err
		}
		name := tableref.Canonical(keySchema, keyName)
		last := len(blockers) - 1
		if last >= 0 && blockers[last].Name == name && blockers[last].Table == tableName && blockers[last].Schema == r.outputSchema(schemaName) {
			blockers[last].Columns = append(blockers[last].Columns, column)
			continue
		}
		blockers = append(blockers, catalog.RemovalBlocker{
			Schema: r.outputSchema(schemaName), Table: tableName, Kind: catalog.RemovalBlockerForeignKey, Name: name,
			Columns: []string{column}, Key: boundKey,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return blockers, nil
}
