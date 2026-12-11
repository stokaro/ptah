package schemaprep

import (
	"strings"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableref"
)

// NamesBesideChecks answers the names a CHECK name Ptah derives for a table of
// schema passes over on dialect, where the server keeps the constraints of a
// schema in one namespace with the other objects of the schema
// ([descriptor.Comparison.SharedObjectNamespace]): the name of each table,
// view, materialized view, routine, sequence and trigger of schema in
// database that the namespace holds, each constraint name its tables declare,
// as constraints of their own or on themselves and their columns
// ([declaredMemberNames]), and each constraint a feature owner defines there.
// An empty schema is the dialect's default schema. It answers nil where the
// dialect keeps no constraints in such a namespace.
//
// Measured on SQL Server 2025, ADD CONSTRAINT t_n_check CHECK fails with error
// 2714 beside a table, a view, a procedure, a scalar or table-valued function,
// a sequence, a DML trigger, a synonym, a security policy or a DEFAULT of that
// name, and runs beside a table type or an alias type of that name, which
// sys.types holds. A synonym and a security policy are feature owners'
// objects, which this function does not read, so a CHECK the declaration
// leaves unnamed can still take the name of one and fail on the server.
//
// The SQL reader names a table CHECK as it reads the statement that declares
// it, and [AssignDefaultCheckNames] names a column CHECK, and a table CHECK
// of any other source, after the read. Both pass over these names, so neither
// gives a CHECK a name another object of the schema holds: counted in two
// places, the two lists agree when the second is written and part when the
// first changes, and a CHECK takes a name a DEFAULT or a view holds.
func NamesBesideChecks(database *schemamodel.Database, schema, dialect string) []string {
	namespace := describe(dialect).objectNamespace
	if database == nil || !namespace.Constraints {
		return nil
	}
	semantics := identifier.ForDialect(dialect)
	in := func(qualified, own string) bool {
		if own == "" {
			if ref, ok := tableref.Parse(qualified); ok {
				own = ref.Schema
			}
		}
		return sameObjectSchema(own, schema, semantics.DefaultSchema)
	}
	leaf := func(qualified string) string {
		if ref, ok := tableref.Parse(qualified); ok {
			return ref.Name
		}
		return qualified
	}
	var names []string
	add := func(shared bool, qualified, own string) {
		if shared && in(qualified, own) {
			names = append(names, leaf(qualified))
		}
	}
	tableSchemas := make(map[string]string, len(database.Tables))
	for _, table := range database.Tables {
		tableSchemas[table.QualifiedName()] = table.Schema
		if !in(table.Name, table.Schema) {
			continue
		}
		if namespace.Tables {
			names = append(names, leaf(table.Name))
		}
		for name := range declaredConstraintNames(table, database.Constraints) {
			names = append(names, name)
		}
		names = append(names, declaredMemberNames(table, database.Fields)...)
	}
	for _, view := range database.Views {
		add(namespace.Views, view.Name, "")
	}
	for _, view := range database.MaterializedViews {
		add(namespace.MaterializedViews, view.Name, "")
	}
	for _, function := range database.Functions {
		add(namespace.Routines, function.Name, "")
	}
	for _, sequence := range database.Sequences {
		add(namespace.Sequences, sequence.Name, sequence.Schema)
	}
	for _, trigger := range database.Triggers {
		if namespace.Triggers && in(trigger.Table, tableSchemas[trigger.Table]) {
			names = append(names, leaf(trigger.Name))
		}
	}
	for _, defined := range schemaext.DefinedConstraints(database.FeatureObjects) {
		own := defined.Ref.Schema.Source
		if defined.Ref.Schema.Defaulted {
			own = ""
		}
		if sameObjectSchema(own, schema, semantics.DefaultSchema) {
			names = append(names, defined.Ref.Name.Source)
		}
	}
	return names
}

// sameObjectSchema reports whether two schema names, each empty for
// defaultSchema, name one schema. Names compare without case, as
// [checkNameScope] keys a scope.
func sameObjectSchema(a, b, defaultSchema string) bool {
	if a == "" {
		a = defaultSchema
	}
	if b == "" {
		b = defaultSchema
	}
	return strings.EqualFold(a, b)
}
