package schemaprep

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/sqlqualifier"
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
// The names of types go too, in a column, in the definition of another type and
// in the signature of a routine. A type that has the name of a built-in type
// keeps its schema where it is declared and in every reference, because without
// it the name means the built-in type.
// Bodies, expressions and defaults are SQL text and keep the names they were
// written with.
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

	typeName := func(written string) string {
		if bare := name(written); !storedNameIsBuiltInType(bare, targetPlatform) {
			return bare
		}
		return written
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
	enums := make(map[string]string, len(database.Enums))
	unplaced.Enums = mapSlice(database.Enums, func(enum schemamodel.Enum) schemamodel.Enum {
		written := enum.Name
		if !storedNameIsBuiltInType(enum.Name, targetPlatform) {
			enum.Schema = owner(enum.Schema)
		}
		enum.Name = typeName(enum.Name)
		enums[written] = enum.Name
		return enum
	})
	unplaced.Functions = mapSlice(database.Functions, func(function schemamodel.Function) schemamodel.Function {
		function.Name = name(function.Name)
		function.Parameters = unplacedTypes(function.Parameters, schema, targetPlatform)
		function.Returns = unplacedTypes(function.Returns, schema, targetPlatform)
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
		database: unchanged, object: typeName,
	})
	unplaced.Fields = mapSlice(unplaced.Fields, func(field schemamodel.Field) schemamodel.Field {
		// A column of an enum spells its type as the declaration names the
		// enum, which need not be SQL, and a renderer finds the enum by that.
		if enum, ok := enums[field.Type]; ok {
			field.Type = enum
			return field
		}
		field.Type = unplacedTypes(field.Type, schema, targetPlatform)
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

// storedNameIsBuiltInType reports whether a type stored under name means a
// built-in type once no schema stands in front of it. The search path of a
// session finds the built-in type money before any other, quoted or not.
func storedNameIsBuiltInType(name, targetPlatform string) bool {
	return NamesBuiltInType(targetPlatform, tableref.CanonicalExact("", name))
}

// unplacedTypes is SQL text that names data types, a column type or the
// parameters of a routine, with each type of schema named without it. The rest
// of the text stays as written, so a name keeps the quotes that hold its case:
// app."Amount" becomes "Amount", since a bare Amount names the type amount.
func unplacedTypes(text, schema, targetPlatform string) string {
	return sqlqualifier.ExpressionExcept(text, targetPlatform, schema, func(name string) bool {
		return NamesBuiltInType(targetPlatform, name)
	})
}

// referrer is implemented by the value of a feature object whose definition
// names other objects as SQL text, such as a composite type, whose attributes
// have types.
type referrer interface {
	// WithReferences returns an independent copy of the value with each name
	// it refers to replaced by respell's answer for it.
	WithReferences(respell func(string) string) schemaext.Value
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
// the comparison binds it to the schema of the connection. The types and the
// functions a value names lose schema as the type of a column does, and the
// rest of the value keeps what the source wrote, as [placedFeatureObjects]
// leaves it.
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
		_, isType := all[i].Value.(schemaext.TypeDefiner)
		staysNamed := isType && storedNameIsBuiltInType(all[i].Ref.Name.Source, targetPlatform)
		if all[i].Ref.Schema.Authored() == schema && !staysNamed {
			all[i].Ref.Schema = part
		}
		if value, ok := all[i].Value.(referrer); ok {
			all[i].Value = value.WithReferences(func(name string) string {
				return unplacedTypes(name, schema, targetPlatform)
			})
		}
	}
	unplaced, err := schemaext.NewObjects(all...)
	if err != nil {
		return schemaext.Objects{}, fmt.Errorf("take schema %q off the feature objects: %w", schema, err)
	}
	return unplaced, nil
}
