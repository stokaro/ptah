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
