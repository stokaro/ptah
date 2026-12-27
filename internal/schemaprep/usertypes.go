package schemaprep

import (
	"maps"
	"strings"

	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/declaredenum"
	"ptah.run/internal/pgtypename"
)

// DeclaredUserTypes is the vocabulary used to qualify column references to
// schema-scoped user types.
type DeclaredUserTypes struct {
	Enums []schemamodel.Enum
	// Defined are the types feature owners' objects define, such as a
	// domain or a composite type, which a column names by its name.
	Defined []schemaext.DefinedType
}

// QualifyDeclaredUserTypes returns a shallow database clone whose fields name
// unambiguous schema-scoped user types. The declaration is never mutated.
//
// The whole schema is required because a column carries only a type name while
// the declaration carries its schema. Bare built-in names and names declared
// more than once stay untouched: guessing there can silently retype a column.
// This was measured on PostgreSQL 17.10 with a user domain named money beside
// a pg_catalog money column (stokaro/ptah#1138).
func QualifyDeclaredUserTypes(database *schemamodel.Database, targetPlatform string) *schemamodel.Database {
	if database == nil {
		return nil
	}
	clone := *database
	clone.Fields = QualifyFieldUserTypes(database.Fields, DeclaredUserTypes{
		Enums:   database.Enums,
		Defined: schemaext.DefinedTypes(database.FeatureObjects),
	}, targetPlatform)
	return &clone
}

// QualifyFieldUserTypes returns fields whose type names identify the schema of
// an unambiguously declared user type. It preserves already-qualified,
// ambiguous, and built-in names. On a target of the PostgreSQL family the name
// is also written with the quotes it needs, as [pgtypename.Declared.Spelled]
// writes it.
func QualifyFieldUserTypes(
	fields []schemamodel.Field,
	declared DeclaredUserTypes,
	targetPlatform string,
) []schemamodel.Field {
	spelled := declaredTypeSpelling(declared, targetPlatform)
	if spelled == nil {
		return fields
	}
	qualified := make([]schemamodel.Field, len(fields))
	copy(qualified, fields)
	for i := range qualified {
		qualified[i].Type = spelled(qualified[i])
	}
	return qualified
}

// declaredTypeSpelling returns how a column of targetPlatform names the type
// it has among declared, and nil where declared changes no column.
func declaredTypeSpelling(declared DeclaredUserTypes, targetPlatform string) func(schemamodel.Field) string {
	if describe(targetPlatform).preparation.PostgresBuiltInTypes {
		types := postgresTypes(declared)
		if len(types) == 0 {
			return nil
		}
		return func(field schemamodel.Field) string { return types.Spelled(typeSpelling(field)) }
	}
	scalars, arrays := declaredUserTypeQualifiers(declared, targetPlatform)
	if len(scalars) == 0 && len(arrays) == 0 {
		return nil
	}
	return func(field schemamodel.Field) string { return qualifyUserTypeReference(field.Type, scalars, arrays) }
}

// typeSpelling is the type of field with what wrote it.
func typeSpelling(field schemamodel.Field) pgtypename.Spelling {
	return pgtypename.Spelling{Text: field.Type, SQL: field.TypeRawSQL}
}

// DeclaredTypeNames are the names of the types databases declare, as a column's
// type resolves them.
func DeclaredTypeNames(databases ...*schemamodel.Database) pgtypename.Declared {
	var types pgtypename.Declared
	for _, database := range databases {
		types = append(types, postgresTypes(DeclaredUserTypes{Enums: database.Enums, Defined: schemaext.DefinedTypes(database.FeatureObjects)})...)
	}
	return types
}

// postgresTypes are the names of declared, as a column's type resolves them.
func postgresTypes(declared DeclaredUserTypes) pgtypename.Declared {
	types := make(pgtypename.Declared, 0, len(declared.Enums)+len(declared.Defined))
	for _, enum := range declared.Enums {
		types = append(types, declaredenum.Declaration(enum.Schema, enum.Name))
	}
	for _, defined := range declared.Defined {
		types = append(types, pgtypename.Declaration{Schema: defined.ID.Schema.Authored(), Name: defined.ID.Name.Source})
	}
	return types
}

// SpelledEnumType is the type of field, a column of enum or of an array of it,
// as targetPlatform has to read it: with the enum's schema and the quotes the
// name needs. targetPlatform is one that emits enums of their own
// ([EmitsStandaloneEnumDefinitions]).
func SpelledEnumType(field schemamodel.Field, enum schemamodel.Enum, targetPlatform string) string {
	if describe(targetPlatform).preparation.PostgresBuiltInTypes {
		return pgtypename.Declared{declaredenum.Declaration(enum.Schema, enum.Name)}.Spelled(typeSpelling(field))
	}
	if field.Type == enum.Name {
		return enum.QualifiedName()
	}
	return field.Type
}

// declaredUserTypeQualifiers maps the bare names of declared to their
// qualified ones for a target outside the PostgreSQL family, scalar and array
// spellings apart: a scalar enum column is spelled by [SpelledEnumType].
func declaredUserTypeQualifiers(
	declared DeclaredUserTypes,
	targetPlatform string,
) (scalars, arrays map[string]string) {
	declare := func(into map[string]string, name, schema, qualified string) {
		name = strings.TrimSpace(name)
		if name == "" || strings.TrimSpace(schema) == "" {
			return
		}
		if _, seen := into[name]; seen {
			into[name] = ""
			return
		}
		into[name] = qualified
	}
	base := make(map[string]string)
	for _, defined := range declared.Defined {
		schema, name := defined.ID.Schema.Authored(), defined.ID.Name.Source
		declare(base, name, schema, schemamodel.QualifyTableName(schema, name))
	}

	scalars = make(map[string]string, len(base))
	maps.Copy(scalars, base)
	for _, enum := range declared.Enums {
		if name := strings.TrimSpace(enum.Name); name != "" {
			scalars[name] = ""
		}
	}
	if !EmitsStandaloneEnumDefinitions(targetPlatform) {
		return scalars, scalars
	}

	arrays = make(map[string]string, len(base)+len(declared.Enums))
	maps.Copy(arrays, base)
	for _, enum := range declared.Enums {
		name := strings.TrimSpace(enum.Name)
		if strings.TrimSpace(enum.Schema) == "" {
			if name != "" {
				arrays[name] = ""
			}
			continue
		}
		declare(arrays, name, enum.Schema, enum.QualifiedName())
	}
	return scalars, arrays
}

func qualifyUserTypeReference(columnType string, scalars, arrays map[string]string) string {
	trimmed := strings.TrimSpace(columnType)
	name, brackets := splitArraySuffix(trimmed)
	if name == "" || strings.Contains(name, ".") {
		return columnType
	}
	qualifiers := scalars
	if brackets != "" {
		qualifiers = arrays
	}
	qualified := qualifiers[name]
	if qualified == "" {
		return columnType
	}
	return qualified + brackets
}

func splitArraySuffix(columnType string) (name, brackets string) {
	end := len(columnType)
	for end > 0 && columnType[end-1] == ']' {
		open := strings.LastIndexByte(columnType[:end-1], '[')
		if open < 0 || !isArrayDimension(columnType[open+1:end-1]) {
			break
		}
		end = open
	}
	return strings.TrimRight(columnType[:end], " "), columnType[end:]
}

func isArrayDimension(text string) bool {
	for _, r := range strings.TrimSpace(text) {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// EmitsStandaloneEnumDefinitions reports whether the target represents enums
// as schema objects instead of lowering their values into each column. It is
// the complement of [InlineEnumDialect].
//
// YDB models an enum neither way: it has no enum column type, no CREATE TYPE
// and no CHECK to emulate one with. The enum stays a declaration of its own
// there so the YDB renderer meets it before any column that names it, and
// refuses it by name.
func EmitsStandaloneEnumDefinitions(targetPlatform string) bool {
	return !InlineEnumDialect(targetPlatform)
}

// NamesBuiltInType reports whether an unqualified type spelling names a
// built-in type on the target ([pgtypename.BuiltIn]), and false on a target
// whose built-in names are not modeled, as its descriptor states
// (descriptor.Preparation.PostgresBuiltInTypes). This guards an ambiguous bare
// name in both schema preparation and comparison. A
// false negative can turn a built-in column into a same-named user type at
// exit 0; a conservative false positive leaves the spelling unchanged and
// fails loudly if the target cannot resolve it.
func NamesBuiltInType(dialect, typeName string) bool {
	return HasPostgresTypeNames(dialect) && pgtypename.BuiltIn(typeName)
}

// HasPostgresTypeNames reports whether a type name on the target is what it is
// on PostgreSQL: a built-in name wins over a created type, and a created type is
// found by its schema and by the letter case its quotes keep.
func HasPostgresTypeNames(dialect string) bool {
	return describe(dialect).preparation.PostgresBuiltInTypes
}
