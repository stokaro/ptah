// Package generatedschema provides reusable views over generated schema data.
package generatedschema

import (
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemamodel"
)

// FieldsForTable returns direct and embedded columns for table.
func FieldsForTable(database *schemamodel.Database, table schemamodel.Table) []schemamodel.Field {
	return schemacapture.FieldsFor(database, table)
}

// TableFields groups materialized columns once for callers that inspect every
// table. Raw embeddings can depend on fields from other structs and must use
// the complete source. Callers must treat the returned columns as read-only.
func TableFields(database *schemamodel.Database) func(schemamodel.Table) []schemamodel.Field {
	byStruct := make(map[string][]schemamodel.Field, len(database.Tables))
	for _, field := range database.Fields {
		byStruct[field.StructName] = append(byStruct[field.StructName], field)
	}
	embedded := make(map[string]bool)
	for _, item := range database.EmbeddedFields {
		embedded[item.StructName] = true
	}
	return func(table schemamodel.Table) []schemamodel.Field {
		if embedded[table.StructName] {
			return FieldsForTable(database, table)
		}
		return byStruct[table.StructName]
	}
}
