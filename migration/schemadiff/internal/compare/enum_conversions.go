package compare

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/catalogfield"
	"ptah.run/internal/declaredenum"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/schemaprep"
)

// EnumConversions records, for each modified enum of diff, the columns database
// holds of the type or of an array of it, with the change that converts them to
// the type created again; see [difftypes.EnumDiff.Conversions]. It runs after
// [EnumsWithSemantics].
//
// The columns come from the database and not from the declaration. A column the
// plan has yet to add cannot be converted, and one the declaration leaves out
// still keeps the old type in use.
func EnumConversions(desired *schemamodel.Database, database *catalog.Database, diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics) {
	if len(diff.EnumsModified) == 0 {
		return
	}
	declared := make(map[tableIdentity]schemamodel.Table, len(desired.Tables))
	for _, table := range desired.Tables {
		declared[tableMapIdentity(table.Schema, table.Name, dialect, semantics)] = table
	}
	for i := range diff.EnumsModified {
		enum := &diff.EnumsModified[i]
		schema, name := enumParts("", enum.EnumName)
		if held, ok := heldEnum(database, schema, name, semantics); ok {
			schema, name = enumParts(held.Schema, held.Name)
		}
		enum.Schema = cmp.Or(schema, semantics.DefaultSchema)
		enum.Namesakes = namesakeSchemas(desired, database, pgtypename.Declaration{Schema: enum.Schema, Name: name}, semantics)
		identity := objectidentity.ID{Schema: objectidentity.Part{Source: enum.Schema}, Name: objectidentity.Part{Source: name}}
		for _, table := range database.Tables {
			if _, _, partition := schemaext.ParentTableOf(table.Facets); partition {
				// The server converts a partition's columns with its parent's
				// and refuses a statement of their own: `cannot alter inherited
				// column "s"`.
				continue
			}
			columns := without(table.Columns, func(column catalog.Column) bool { return !hasEnumType(column, identity, semantics) })
			if len(columns) == 0 {
				continue
			}
			conversion := difftypes.TableDiff{
				TableName: removedTableName(table.Schema, table.Name, dialect), Current: difftypes.TableObservationFor(database, table, dialect, semantics),
			}
			fields := make(map[string]schemamodel.Field)
			if wanted, ok := declared[tableMapIdentity(table.Schema, table.Name, dialect, semantics)]; ok {
				conversion.TableName, conversion.Desired = wanted.QualifiedName(), schemacapture.DeclareTable(desired, wanted, semantics)
				fields, _ = tableColumnMaps(conversion.Desired.Fields, table, semantics)
			}
			for _, column := range columns {
				field, ok := fields[semantics.ColumnIdentityKey(column.Name)]
				if !ok {
					field = catalogfield.Field(column, catalogfield.Options{})
				}
				conversion.ColumnsModified = append(conversion.ColumnsModified, enumConversion(field, column))
			}
			enum.Conversions = append(enum.Conversions, conversion)
		}
		slices.SortFunc(enum.Conversions, func(a, b difftypes.TableDiff) int { return strings.Compare(a.TableName, b.TableName) })
	}
}

// heldEnum is the enum of database called name, in schema where that is known.
// namesakeSchemas are the schemas of the types of either side that have the name
// of enum and are not it.
func namesakeSchemas(desired *schemamodel.Database, database *catalog.Database, enum pgtypename.Declaration, semantics identifier.Semantics) []string {
	var types pgtypename.Declared
	for _, held := range database.Enums {
		types = append(types, declaredenum.Declaration(held.Schema, held.Name))
	}
	for _, defined := range schemaext.DefinedTypes(database.FeatureObjects) {
		types = append(types, pgtypename.Declaration{Schema: defined.ID.Schema.Authored(), Name: defined.ID.Name.Source})
	}
	var schemas []string
	for _, other := range append(types, schemaprep.DeclaredTypeNames(desired)...) {
		schema := cmp.Or(other.Schema, semantics.DefaultSchema)
		if other.Name == enum.Name && schema != enum.Schema && !slices.Contains(schemas, schema) {
			schemas = append(schemas, schema)
		}
	}
	slices.Sort(schemas)
	return schemas
}

func heldEnum(database *catalog.Database, schema, name string, semantics identifier.Semantics) (catalog.Enum, bool) {
	index := slices.IndexFunc(database.Enums, func(enum catalog.Enum) bool {
		heldSchema, heldName := enumParts(enum.Schema, enum.Name)
		return heldName == name && (schema == "" || schema == cmp.Or(heldSchema, semantics.DefaultSchema))
	})
	if index < 0 {
		return catalog.Enum{}, false
	}
	return database.Enums[index], true
}

// hasEnumType reports whether column holds values of enum or arrays of them. A
// column of a domain over the enum has the domain's type.
func hasEnumType(column catalog.Column, enum objectidentity.ID, semantics identifier.Semantics) bool {
	ref, created := heldTypeRef(column, column.RawType())
	return created && ref.Name == enum.Name.Source && cmp.Or(ref.Schema, semantics.DefaultSchema) == enum.Schema.Source
}

// enumConversion changes column to the type created again under its name, as
// field declares the column.
func enumConversion(field schemamodel.Field, column catalog.Column) difftypes.ColumnDiff {
	held := column.RawType()
	return difftypes.ColumnDiff{
		ColumnName: field.Name, Desired: field.Clone(), PreviousType: held,
		Changes: map[string]string{"type": fmt.Sprintf("%s -> %s", held, field.Type)},
	}
}
