package schemamodel

import (
	"fmt"

	"ptah.run/core/ptaherr"
)

// ValidateFieldHosts rejects a column declaration whose struct has no table,
// view, embedding, or managed-data declaration in the assembled schema.
func ValidateFieldHosts(database *Database) error {
	if database == nil || len(database.Fields) == 0 {
		return nil
	}
	if _, err := sourceTableIdentities(database); err != nil {
		return fmt.Errorf("%w: %w", ptaherr.ErrInvalidSchemaDiff, err)
	}
	hosts := declaredFieldHosts(database)
	addEmbeddedFieldHosts(hosts, database)
	for _, field := range database.Fields {
		if !hosts[field.StructName] {
			return fmt.Errorf("%w: column %q on struct %q has no table or embedding",
				ptaherr.ErrInvalidSchemaDiff, field.Name, field.StructName)
		}
	}
	return nil
}

// EmbeddedOnlyFieldOwners names the structs whose fields serve solely as
// sources for embeddings. A projection that keeps the materialized columns and
// discards the embeddings can omit the fields on these structs.
func EmbeddedOnlyFieldOwners(database *Database) map[string]bool {
	if database == nil || len(database.EmbeddedFields)+len(database.EmbeddedSources.Definitions) == 0 {
		return nil
	}
	owners := make(map[string]bool)
	addEmbeddedFieldHosts(owners, database)
	for owner := range declaredFieldHosts(database) {
		delete(owners, owner)
	}
	return owners
}

func declaredFieldHosts(database *Database) map[string]bool {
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
	for _, data := range database.ManagedData {
		if data.StructName != "" {
			hosts[data.StructName] = true
		}
	}
	return hosts
}

func addEmbeddedFieldHosts(hosts map[string]bool, database *Database) {
	for _, definitions := range [][]EmbeddedField{database.EmbeddedFields, database.EmbeddedSources.Definitions} {
		for _, embedded := range definitions {
			hosts[embedded.EmbeddedTypeName] = true
		}
	}
}
