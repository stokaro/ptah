package schemamodel

import (
	"fmt"

	"ptah.run/core/ptaherr"
)

// ValidateFieldHosts rejects a column declaration whose struct has no table,
// view or embedding in the assembled schema.
func ValidateFieldHosts(database *Database) error {
	if database == nil || len(database.Fields) == 0 {
		return nil
	}
	hosts := make(map[string]bool, len(database.Tables))
	for _, table := range database.Tables {
		hosts[table.StructName] = true
		// Catalog-backed declarations can name their host directly rather
		// than pairing it with a Go struct name.
		if table.StructName == "" {
			hosts[table.Name] = true
			hosts[table.QualifiedName()] = true
		}
	}
	for _, view := range database.Views {
		hosts[view.StructName] = true
		if view.StructName == "" {
			hosts[view.Name] = true
		}
	}
	for _, view := range database.MaterializedViews {
		hosts[view.StructName] = true
		if view.StructName == "" {
			hosts[view.Name] = true
		}
	}
	for _, definitions := range [][]EmbeddedField{database.EmbeddedFields, database.EmbeddedSources.Definitions} {
		for _, embedded := range definitions {
			hosts[embedded.EmbeddedTypeName] = true
		}
	}
	for _, field := range database.Fields {
		if !hosts[field.StructName] {
			return fmt.Errorf("%w: column %q on struct %q has no table or embedding",
				ptaherr.ErrInvalidSchemaDiff, field.Name, field.StructName)
		}
	}
	return nil
}
