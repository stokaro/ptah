package declaredenum

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/routineargs"
)

// Used reports, for each of enums, whether db names it: as the type of a
// column or of an array column, among the arguments and the result of a
// routine, or in the definition of a domain, a composite type or a range. A
// filter that keeps those objects has to keep these enums, whatever way each
// one spells the name.
func Used(enums []schemamodel.Enum, db *schemamodel.Database) []bool {
	declared := Of(enums)
	named := make(map[*schemamodel.Enum]bool)
	for _, field := range db.Fields {
		named[declared.Named(field)] = true
	}
	for _, spelling := range routineTypes(db.Functions, func(f schemamodel.Function) (string, string) { return f.Parameters, f.Returns }) {
		named[declared.Referenced(spelling)] = true
	}
	for _, spelling := range definitionTypes(db.FeatureObjects) {
		named[declared.Referenced(spelling)] = true
	}
	used := make([]bool, len(enums))
	for i := range enums {
		used[i] = named[&enums[i]]
	}
	return used
}

// UsedByCatalog is [Used] for the enums of a read. A column names its type by
// the schema and the name the catalog holds. A read leaves out the schema of an
// enum in the connection's own schema, so a type whose schema no enum of its
// name states is that enum. A column that states no schema names every enum of
// its name.
func UsedByCatalog(enums []catalog.Enum, db *catalog.Database) []bool {
	declared := make(pgtypename.Declared, len(enums))
	for i, enum := range enums {
		declared[i] = Declaration(enum.Schema, enum.Name)
	}
	named, anywhere := make(map[pgtypename.Declaration]bool), make(map[string]bool)
	for _, table := range db.Tables {
		for _, column := range table.Columns {
			name, ok := ColumnTypeName(column)
			if !ok {
				continue
			}
			held := pgtypename.Declaration{Schema: column.UDTSchema, Name: name}
			if !slices.Contains(declared, held) {
				held.Schema = ""
			}
			named[held] = true
			anywhere[name] = anywhere[name] || column.UDTSchema == ""
		}
	}
	spellings := routineTypes(db.Functions, func(f catalog.Function) (string, string) { return f.Parameters, f.Returns })
	for _, spelling := range append(spellings, definitionTypes(db.FeatureObjects)...) {
		if found, ok := declared.Find(pgtypename.Spelling{Text: spelling, SQL: true}); ok {
			named[found] = true
		}
	}
	used := make([]bool, len(enums))
	for i, declaration := range declared {
		used[i] = named[declaration] || anywhere[declaration.Name]
	}
	return used
}

// Keep returns the enums, declared or read, that keep reports true for, by
// their index in enums.
func Keep[T any](enums []T, keep func(index int) bool) []T {
	kept := make([]T, 0, len(enums))
	for i := range enums {
		if keep(i) {
			kept = append(kept, enums[i])
		}
	}
	return kept
}

// ColumnTypeName is the catalog name of the user-defined type a read column
// has, or has an array of, without its schema, and false for a column of a
// built-in type.
func ColumnTypeName(column catalog.Column) (string, bool) {
	if column.UDTName == "" {
		return "", false
	}
	switch strings.ToUpper(column.DataType) {
	case "USER-DEFINED", "":
		return column.UDTName, true
	case "ARRAY":
		name := strings.TrimPrefix(column.UDTName, "_")
		return name, name != ""
	default:
		return "", false
	}
}

// routineTypes are the types routines take and return, as each spells them.
func routineTypes[T any](routines []T, signature func(T) (parameters, returns string)) []string {
	var types []string
	for _, routine := range routines {
		parameters, returns := signature(routine)
		types = append(types, routineargs.ArgumentTypes(parameters)...)
		types = append(types, routineargs.ResultTypes(returns)...)
	}
	return types
}

// definitionTypes are the types the definitions of domains, composite types
// and ranges name.
func definitionTypes(objects schemaext.Objects) []string {
	var types []string
	for _, defined := range schemaext.DefinedTypes(objects) {
		types = append(types, defined.References...)
	}
	return types
}
