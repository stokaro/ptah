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
// ([declaredMemberNames]), and the name of each feature object of schema that
// holds one there ([FeatureNamesBesideChecks]). An empty schema is the
// dialect's default schema. It answers nil where the dialect keeps no
// constraints in such a namespace.
//
// Measured on SQL Server 2025, ADD CONSTRAINT t_n_check CHECK fails with error
// 2714 beside a table, a view, a procedure, a scalar or table-valued function,
// a sequence, a DML trigger, a synonym, a security policy or a DEFAULT of that
// name, and runs beside a table type or an alias type of that name, which
// sys.types holds. No SQL Server feature owner defines a constraint
// ([schemaext.DefinedConstraints]); a named DEFAULT is a column's, among the
// member names.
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
	return append(names, FeatureNamesBesideChecks(database.FeatureObjects, schema, dialect)...)
}

// HeldFeatureObjects is the [HeldNamesBesideChecks] of a database that holds
// Objects, compared on Dialect: the names its feature objects hold in the
// object namespace of a schema ([FeatureNamesBesideChecks]).
type HeldFeatureObjects struct {
	Objects schemaext.Objects
	Dialect string
}

// HeldNamesBesideChecks returns the names the feature objects hold in the
// object namespace of schema.
func (h HeldFeatureObjects) HeldNamesBesideChecks(schema string) []string {
	return FeatureNamesBesideChecks(h.Objects, schema, h.Dialect)
}

// FeatureNamesBesideChecks answers the names the feature objects among objects
// hold in the object namespace of schema on dialect
// ([schemaext.SchemaNameHolder]), in object identity order, where the dialect
// keeps the constraints of a schema in that namespace too. An empty schema,
// and an object whose schema the target's default filled in, are the
// dialect's default schema. It answers nil on any other dialect.
//
// [NamesBesideChecks] reads the declaration's objects through it, and a
// comparison reads the compared database's ([HeldNamesBesideChecks]): a
// security policy the declaration leaves to the database keeps its name past
// the plan, and a CHECK given that name fails with error 2714 (measured on SQL
// Server 2025).
func FeatureNamesBesideChecks(objects schemaext.Objects, schema, dialect string) []string {
	if !describe(dialect).objectNamespace.Constraints {
		return nil
	}
	defaultSchema := identifier.ForDialect(dialect).DefaultSchema
	var names []string
	for _, ref := range schemaext.SchemaNames(objects) {
		own := ref.Schema.Source
		if ref.Schema.Defaulted {
			own = ""
		}
		if sameObjectSchema(own, schema, defaultSchema) {
			names = append(names, ref.Name.Source)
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
