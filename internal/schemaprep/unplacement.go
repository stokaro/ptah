package schemaprep

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// WithoutSchema returns a copy of database in which every object of schema,
// and every reference to one, is written without the schema, as a source that
// names no schema writes it. It is the inverse of [PlaceUnqualified] and covers
// the same names. database is not modified, and an empty schema returns it as
// it is. It fails only when two feature objects become one identity, one
// written without a schema and one naming schema.
//
// A migration written from the result holds no schema name, so it can run in
// any schema: the session that runs it decides. An HCL document states the
// schema of every table, and only this takes it off.
//
// A column type that has the name of a built-in type keeps its schema, because
// without it the name means the built-in type. Bodies, expressions and
// defaults are SQL text and keep the names they were written with.
func WithoutSchema(database *schemamodel.Database, schema, targetPlatform string) (*schemamodel.Database, error) {
	if database == nil || strings.TrimSpace(schema) == "" {
		return database, nil
	}
	objects, err := unplacedFeatureObjects(database.FeatureObjects, schema, targetPlatform)
	if err != nil {
		return nil, err
	}
	unplaced := *database
	unplaced.FeatureObjects = objects
	name := func(name string) string { return unplacedName(name, schema) }
	owner := func(owner string) string {
		if owner == schema {
			return ""
		}
		return owner
	}

	unplaced.Tables = slices.Clone(database.Tables)
	for i := range unplaced.Tables {
		table := &unplaced.Tables[i]
		table.Schema = owner(table.Schema)
		if table.Facets, err = unplacedTableParent(table.Facets, schema); err != nil {
			return nil, fmt.Errorf("take the schema off the parent of table %q: %w", table.Name, err)
		}
	}
	unplaced.Sequences = mapSlice(database.Sequences, func(sequence schemamodel.Sequence) schemamodel.Sequence {
		sequence.Schema, sequence.Name = owner(sequence.Schema), name(sequence.Name)
		return sequence
	})
	unplaced.Enums = mapSlice(database.Enums, func(enum schemamodel.Enum) schemamodel.Enum {
		enum.Schema, enum.Name = owner(enum.Schema), name(enum.Name)
		return enum
	})
	unplaced.Functions = mapSlice(database.Functions, func(function schemamodel.Function) schemamodel.Function {
		function.Name = name(function.Name)
		return function
	})
	unplaced.Views = mapSlice(database.Views, func(view schemamodel.View) schemamodel.View {
		view.Name = name(view.Name)
		return view
	})
	unplaced.MaterializedViews = mapSlice(database.MaterializedViews, func(view schemamodel.MaterializedView) schemamodel.MaterializedView {
		view.Name = name(view.Name)
		return view
	})
	unplaced.ManagedData = mapSlice(database.ManagedData, func(data schemamodel.ManagedData) schemamodel.ManagedData {
		data.Schema, data.Table = owner(data.Schema), name(data.Table)
		return data
	})
	routine := func(reference string) string { return placedReference(reference, name) }
	placeReferences(&unplaced, referenceMaps{
		relation: name, sequence: name, routine: routine, anyDeclared: routine,
		database: unchanged, object: name,
	})
	unplaced.Fields = mapSlice(unplaced.Fields, func(field schemamodel.Field) schemamodel.Field {
		field.Type = unplacedType(field.Type, schema, targetPlatform)
		return field
	})
	return &unplaced, nil
}

// unplacedName is name without schema when it names an object of schema, and
// name otherwise.
func unplacedName(name, schema string) string {
	ref, ok := tableref.Parse(name)
	if !ok || !ref.Qualified || ref.Schema != schema {
		return name
	}
	return tableref.Canonical("", ref.Name)
}

// unplacedType is a column type, or an array of one, without schema when it
// names a type of schema.
func unplacedType(columnType, schema, targetPlatform string) string {
	name, brackets := splitArraySuffix(strings.TrimSpace(columnType))
	bare := unplacedName(name, schema)
	if bare == name || NamesBuiltInType(targetPlatform, bare) {
		return columnType
	}
	return bare + brackets
}

// unplacedTableParent is facets with the parent a value names in schema named
// without it.
func unplacedTableParent(facets schemaext.Facets, schema string) (schemaext.Facets, error) {
	values, err := facets.Values()
	if err != nil {
		return schemaext.Facets{}, err
	}
	for _, value := range values {
		parent, ok := value.(schemaext.PlacedTableParent)
		if !ok {
			continue
		}
		if parentSchema, _ := parent.ParentTable(); parentSchema != schema {
			continue
		}
		if facets, err = facets.Replace(parent.WithParentSchema("")); err != nil {
			return schemaext.Facets{}, err
		}
	}
	return facets, nil
}

// unplacedFeatureObjects is objects with every identity in schema left to the
// target's default schema instead, as a source that names no schema leaves it;
// the comparison binds it to the schema of the connection. The value keeps what
// the source wrote, as [placedFeatureObjects] leaves it.
func unplacedFeatureObjects(objects schemaext.Objects, schema, targetPlatform string) (schemaext.Objects, error) {
	if objects.IsZero() {
		return objects, nil
	}
	all, err := objects.All()
	if err != nil {
		return schemaext.Objects{}, err
	}
	part := objectidentity.NewBuilder(identifier.ForDialect(targetPlatform)).TableParts("", "unplaced").Schema
	for i := range all {
		if all[i].Ref.Schema.Authored() == schema {
			all[i].Ref.Schema = part
		}
	}
	unplaced, err := schemaext.NewObjects(all...)
	if err != nil {
		return schemaext.Objects{}, fmt.Errorf("take schema %q off the feature objects: %w", schema, err)
	}
	return unplaced, nil
}
