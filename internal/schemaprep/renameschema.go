package schemaprep

import (
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// RenameSchema returns a copy of database in which each object of the schema
// from is an object of the schema to: the schema's own entry, every object
// declared in it, and every reference [placeReferences] lists to one of them.
// A document that also declares to keeps one entry, its own. An object of
// another schema, and a name written without a schema, stay as they are.
//
// It is for a document read from one schema of a database that is compared
// with another schema. A read may name the schema on each object, as SQL
// Server's does: renamed on the schema's entry alone, the document still
// declares its tables in from, and a plan creates them there.
//
// The text of a view, a routine, a default or a check keeps the name it was
// written with, and so do the feature objects, which their owners name.
func RenameSchema(database *schemamodel.Database, from, to string) (*schemamodel.Database, error) {
	if database == nil || from == to {
		return database, nil
	}
	schema := func(name string) string {
		if name == from {
			return to
		}
		return name
	}
	object := func(name string) string {
		ref, ok := tableref.Parse(name)
		if !ok || !ref.Qualified || ref.Schema != from {
			return name
		}
		return tableref.Canonical(to, ref.Name)
	}
	routine := func(reference string) string { return placedRoutine(reference, object) }
	renamed := placedDeclarations(database, declarationMaps{
		database: schema, relation: func(_, name string) string { return object(name) }, object: object, body: unchanged,
	})
	renamed.Schemas = mergedSchemas(database.Schemas, renamed.Schemas)
	renamed.ManagedData = placedRows(database.ManagedData, schema, object)
	for i, table := range renamed.Tables {
		facets, err := renamedTableParent(table.Facets, from, to)
		if err != nil {
			return nil, fmt.Errorf("name the parent of table %q in %q: %w", table.Name, to, err)
		}
		renamed.Tables[i].Facets = facets
	}
	placeReferences(&renamed, referenceMaps{
		relation: object, sequence: object, routine: routine, anyDeclared: routine, database: schema, object: object,
	})
	return &renamed, nil
}

// mergedSchemas is renamed without an entry whose new name written already
// declares.
func mergedSchemas(written, renamed []schemamodel.Schema) []schemamodel.Schema {
	declared := make(map[string]bool, len(written))
	for _, schema := range written {
		declared[schema.Name] = true
	}
	var merged []schemamodel.Schema
	for i, schema := range renamed {
		if schema.Name == written[i].Name || !declared[schema.Name] {
			merged = append(merged, schema)
		}
	}
	return merged
}

// renamedTableParent is facets with a parent in the schema from in the schema
// to instead.
func renamedTableParent(facets schemaext.Facets, from, to string) (schemaext.Facets, error) {
	values, err := facets.Values()
	if err != nil {
		return schemaext.Facets{}, err
	}
	for _, value := range values {
		parent, ok := value.(schemaext.PlacedTableParent)
		if !ok {
			continue
		}
		if schema, _ := parent.ParentTable(); schema != from {
			continue
		}
		if facets, err = facets.Replace(parent.WithParentSchema(to)); err != nil {
			return schemaext.Facets{}, err
		}
	}
	return facets, nil
}
