package schemascope

import (
	"slices"
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
)

// DeclaredSchemaNames is every schema a desired state names, over the
// declarations that carry one. A document may name a schema by declaring a
// block for it or by qualifying an object with it, and both have to count: an
// inspected document does the first, a hand-written one often only the second.
//
// A default privilege's schema is its home the same way a table's is: `IN
// SCHEMA app` is where the object lives, and it can be the document's only
// mention of `app`. Leave it out and the current side never reads that schema,
// so a default privilege the database already has reads as absent and every run
// plans it again.
//
// Grants are not walked here. A grant is written against a target object, which
// a document usually declares in its own right, so the schema is already on
// this list by the time the grant is read.
//
// A feature value contributes its [schemaext.SchemaPlacement] only when its
// identity is qualified by the same schema, so the object lives there, as a
// default privilege's does. The name is used without SQL quoting or trimming.
// An extension's identity names no schema: its installation schema holds the
// extension's members, and it is pg_catalog for plpgsql. Reading it would
// report every system catalog index as an object to drop. Invalid text or an
// unreadable captured value returns no names.
func DeclaredSchemaNames(desired *schemamodel.Database) ([]string, error) {
	if desired == nil {
		return nil, nil
	}
	var names []string
	add := func(name string) {
		if strings.TrimSpace(name) != "" {
			names = append(names, name)
		}
	}
	for _, schema := range desired.Schemas {
		add(schema.Name)
	}
	for _, table := range desired.Tables {
		add(table.Schema)
	}
	for _, view := range desired.Views {
		add(qualifier(view.Name))
	}
	for _, view := range desired.MaterializedViews {
		add(qualifier(view.Name))
	}
	for _, routine := range desired.Functions {
		add(qualifier(routine.Name))
	}
	for _, sequence := range desired.Sequences {
		add(sequence.Schema)
	}
	// An owner's type names its schema; see [schemaext.TypeDefiner].
	for _, defined := range schemaext.DefinedTypes(desired.FeatureObjects) {
		add(defined.ID.Schema.Authored())
	}
	objects, err := desired.FeatureObjects.All()
	if err != nil {
		return nil, err
	}
	for _, object := range objects {
		placement, ok := object.Value.(schemaext.SchemaPlacement)
		if !ok {
			continue
		}
		name := placement.PlacementSchema(object.Ref)
		if err := schemaext.ValidText("declared schema", name); err != nil {
			return nil, err
		}
		if name != "" && name == object.Ref.Schema.Source {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}
