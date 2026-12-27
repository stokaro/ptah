package compare

import (
	"cmp"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/pgtypename"
)

// RebuiltTypeColumns records on diff each column of the database whose type a
// change of diff drops and creates again, or is built from such a type. The
// server refuses the drop while the column has it.
func RebuiltTypeColumns(database *catalog.Database, diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics) {
	named := func(id objectidentity.ID) pgtypename.Declaration {
		return pgtypename.Declaration{Schema: cmp.Or(id.Schema.Authored(), semantics.DefaultSchema), Name: id.Name.Source}
	}
	var held pgtypename.Declared
	types := schemaext.DefinedTypes(database.FeatureObjects)
	for _, defined := range types {
		held = append(held, named(defined.ID))
	}
	for _, change := range diff.FeatureChanges {
		if rebuild, ok := change.Value.(schemaext.TypeRebuilder); !ok || !rebuild.RebuildsType() {
			continue
		}
		rebuilt := pgtypename.Declared{named(change.Subject)}
		for before := 0; before < len(rebuilt); {
			before = len(rebuilt)
			for i, defined := range types {
				if !slices.Contains(rebuilt, held[i]) && namesOneOf(defined.References, held, rebuilt) {
					rebuilt = append(rebuilt, held[i])
				}
			}
		}
		for _, table := range database.Tables {
			if _, _, partition := schemaext.ParentTableOf(table.Facets); partition {
				continue
			}
			for _, column := range table.Columns {
				ref, created := heldTypeRef(column, column.RawType())
				if created && slices.Contains(rebuilt, pgtypename.Declaration{Schema: cmp.Or(ref.Schema, semantics.DefaultSchema), Name: ref.Name}) {
					diff.RebuiltTypeColumns = append(diff.RebuiltTypeColumns, difftypes.TypeColumn{
						Type: change.Subject, Table: removedTableName(table.Schema, table.Name, dialect), Column: column.Name,
					})
				}
			}
		}
	}
}

// namesOneOf reports whether one of spellings, the types a held type is built
// from, is one of rebuilt. held are all types of the database.
func namesOneOf(spellings []string, held, rebuilt pgtypename.Declared) bool {
	return slices.ContainsFunc(spellings, func(spelling string) bool {
		found, ok := held.Find(pgtypename.Spelling{Text: spelling, SQL: true})
		return ok && slices.Contains(rebuilt, found)
	})
}
