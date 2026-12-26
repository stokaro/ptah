// Package declaredenum answers which declared enum type a column has. The
// lowering, the schema scopes, the comparison and the exporters ask it, so
// each spelling of an enum's name is read alike by all of them: with a schema,
// in quotes, or as an array.
package declaredenum

import (
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/pgtypename"
	"ptah.run/internal/tableref"
)

// Enums are the enum types a schema declares, which a column's type may name.
type Enums struct {
	enums    []schemamodel.Enum
	declared pgtypename.Declared
}

// Of reads the enum types enums declares.
func Of(enums []schemamodel.Enum) Enums {
	declared := make(pgtypename.Declared, len(enums))
	for i, enum := range enums {
		declared[i] = Declaration(enum.Schema, enum.Name)
	}
	return Enums{enums: enums, declared: declared}
}

// Declaration is the declaration of an enum described as schema and name. A
// SQL schema file leaves the schema in the name, as in app.mood, and quotes a
// name that holds a dot of its own.
func Declaration(schema, name string) pgtypename.Declaration {
	if strings.TrimSpace(schema) != "" {
		return pgtypename.Declaration{Schema: schema, Name: name}
	}
	if ref, ok := tableref.Parse(name); ok {
		return pgtypename.Declaration{Schema: ref.Schema, Name: ref.Name}
	}
	return pgtypename.Declaration{Name: strings.TrimSpace(name)}
}

// Named returns the enum the type of field names, or the enum of an array, and
// nil when it names none, as [pgtypename.Declared.Find] resolves the name. It
// is the one test of whether a column is an enum column: a declaration makes a
// type an enum, not the way its name is spelled, so an enum called
// "status_kind" is one as much as an enum called "enum_status" is.
func (e Enums) Named(field schemamodel.Field) *schemamodel.Enum {
	if len(e.enums) == 0 {
		return nil
	}
	return e.find(pgtypename.Spelling{Text: field.Type, SQL: field.TypeRawSQL})
}

// Referenced returns the enum a type written in SQL names, such as the type of
// a routine's argument, and nil when it names none.
func (e Enums) Referenced(spelling string) *schemamodel.Enum {
	return e.find(pgtypename.Spelling{Text: spelling, SQL: true})
}

func (e Enums) find(spelling pgtypename.Spelling) *schemamodel.Enum {
	found, ok := e.declared.Find(spelling)
	if !ok {
		return nil
	}
	for i, declaration := range e.declared {
		if declaration == found {
			return &e.enums[i]
		}
	}
	return nil
}

// NameColumns returns a copy of db whose enum columns are typed by the name of
// the enum's declaration, and db itself when it declares no enum. An exporter
// writes for a reader that is no SQL parser: a Go annotation, an OpenAPI
// component or a protobuf enum is found by that name, without the schema and
// the quotes the SQL type needs. An array keeps its marker. An enum named as a
// built-in type is keeps its SQL spelling, since the bare name is the built-in
// type's.
func NameColumns(db *schemamodel.Database) *schemamodel.Database {
	if db == nil || len(db.Enums) == 0 {
		return db
	}
	declared := Of(db.Enums)
	named := *db
	named.Fields = slices.Clone(db.Fields)
	for i, field := range named.Fields {
		enum := declared.Named(field)
		if enum == nil || pgtypename.BuiltIn(enum.Name) && field.Type != enum.Name {
			continue
		}
		named.Fields[i].Type = enum.Name
		if strings.HasSuffix(strings.TrimSpace(field.Type), "]") {
			named.Fields[i].Type += "[]"
		}
	}
	return &named
}
