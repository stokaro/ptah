package schemaprep

import (
	"strings"

	"ptah.run/core/schemamodel"
)

// declarationMaps are the functions a document's own declarations are mapped
// by: a schema, the name of a table, a view or a sequence declared in a
// schema, the name of any other object, which may carry its schema, and the
// body of a view.
type declarationMaps struct {
	database func(string) string
	relation func(schema, name string) string
	object   func(string) string
	body     func(string) string
}

// placedDeclarations is a copy of database with the name of each object it
// declares mapped by by. The references objects make to each other are mapped
// by [placeReferences], and the declared rows by [placedRows].
//
// [RespellReadNames] and [RenameSchema] read this one list of declarations.
func placedDeclarations(database *schemamodel.Database, by declarationMaps) schemamodel.Database {
	placed := *database
	placed.Schemas = mapSlice(database.Schemas, func(schema schemamodel.Schema) schemamodel.Schema {
		schema.Name = by.database(schema.Name)
		return schema
	})
	placed.Tables = mapSlice(database.Tables, func(table schemamodel.Table) schemamodel.Table {
		table.Schema = by.database(table.Schema)
		table.Name = by.relation(table.Schema, table.Name)
		return table
	})
	placed.Sequences = mapSlice(database.Sequences, func(sequence schemamodel.Sequence) schemamodel.Sequence {
		sequence.Schema = by.database(sequence.Schema)
		sequence.Name = by.relation(sequence.Schema, sequence.Name)
		return sequence
	})
	placed.Enums = mapSlice(database.Enums, func(enum schemamodel.Enum) schemamodel.Enum {
		enum.Schema = by.database(enum.Schema)
		enum.Name = by.object(enum.Name)
		return enum
	})
	placed.Functions = mapSlice(database.Functions, func(function schemamodel.Function) schemamodel.Function {
		function.Name = by.object(function.Name)
		return function
	})
	placed.Views = mapSlice(database.Views, func(view schemamodel.View) schemamodel.View {
		view.Name = by.relation("", view.Name)
		view.Body = by.body(view.Body)
		return view
	})
	placed.MaterializedViews = mapSlice(database.MaterializedViews, func(view schemamodel.MaterializedView) schemamodel.MaterializedView {
		view.Name = by.object(view.Name)
		return view
	})
	return placed
}

// placedRows is the declared rows of rows with the schema and the name of
// their table mapped.
func placedRows(rows []schemamodel.ManagedData, database, relation func(string) string) []schemamodel.ManagedData {
	return mapSlice(rows, func(data schemamodel.ManagedData) schemamodel.ManagedData {
		data.Schema = database(data.Schema)
		data.Table = relation(data.Table)
		return data
	})
}

// placedRoutine is reference, a routine written as `name` or
// `name(arguments)`, with its name mapped by place.
func placedRoutine(reference string, place func(string) string) string {
	name, arguments, called := strings.Cut(strings.TrimSpace(reference), "(")
	name = strings.TrimSpace(name)
	placed := place(name)
	switch {
	case placed == name:
		return reference
	case called:
		return placed + "(" + arguments
	default:
		return placed
	}
}
