package schemaprep

import (
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// Qualifies reports whether database writes a schema on an object it declares
// or on a reference to another one, column types included. A schema block and
// a grant on a schema name the schema itself and are not counted.
func Qualifies(database *schemamodel.Database) bool {
	if database == nil {
		return false
	}
	qualified := false
	see := func(name string) string {
		if ref, ok := tableref.Parse(name); ok && ref.Qualified {
			qualified = true
		}
		return name
	}
	// The walk replaces the slices of a copy, and each map returns the name it
	// was given.
	walked := *database
	placeReferences(&walked, referenceMaps{
		relation: see, sequence: see, routine: see, anyDeclared: see, object: see, database: unchanged,
	})
	for _, table := range database.Tables {
		qualified = qualified || table.Schema != ""
	}
	for _, sequence := range database.Sequences {
		qualified = qualified || sequence.Schema != ""
	}
	for _, enum := range database.Enums {
		see(enum.Name)
		qualified = qualified || enum.Schema != ""
	}
	for _, view := range database.Views {
		see(view.Name)
	}
	for _, view := range database.MaterializedViews {
		see(view.Name)
	}
	for _, function := range database.Functions {
		see(function.Name)
	}
	for _, field := range database.Fields {
		see(field.Type)
	}
	for _, data := range database.ManagedData {
		qualified = qualified || data.Schema != ""
	}
	return qualified
}
