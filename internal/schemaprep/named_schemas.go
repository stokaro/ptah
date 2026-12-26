package schemaprep

import (
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// NamedSchemas returns the name of each schema that an object of database is
// in or that a reference of one names. The empty name is among them when an
// object is written without a schema. A reference written without one adds
// nothing, because the object it names is counted where it is declared.
//
// The references are the ones [WithoutSchema] takes a schema off. A schema that
// only SQL text names, such as the body of a view, is not among them, and
// neither is a declared schema that nothing is in.
func NamedSchemas(database *schemamodel.Database) map[string]bool {
	named := make(map[string]bool)
	if database == nil {
		return named
	}
	object := func(schema, name string) {
		if schema = strings.TrimSpace(schema); schema == "" {
			ref, _ := tableref.Parse(name)
			schema = ref.Schema
		}
		named[schema] = true
	}
	for _, table := range database.Tables {
		object(table.Schema, table.Name)
	}
	for _, sequence := range database.Sequences {
		object(sequence.Schema, sequence.Name)
	}
	for _, function := range database.Functions {
		object("", function.Name)
	}
	for _, view := range database.Views {
		object("", view.Name)
	}
	for _, view := range database.MaterializedViews {
		object("", view.Name)
	}
	reference := func(name string) string {
		if ref, ok := tableref.Parse(name); ok && ref.Qualified {
			named[ref.Schema] = true
		}
		return name
	}
	for _, ref := range database.FeatureObjects.Refs() {
		if schema := ref.Schema.Authored(); schema != "" {
			named[schema] = true
		}
	}
	for _, data := range database.ManagedData {
		if schema := strings.TrimSpace(data.Schema); schema != "" {
			named[schema] = true
			continue
		}
		reference(data.Table)
	}
	references := *database
	placeReferences(&references, referenceMaps{
		relation: reference, sequence: reference,
		routine:     func(name string) string { return placedReference(name, reference) },
		anyDeclared: reference, database: unchanged, object: reference,
	})
	return named
}
