package schemaprep

import (
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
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
	fields := FieldsByStruct(database.Fields)
	constraints := ConstraintsByTable(database.Constraints)
	for _, table := range database.Tables {
		tableSchemas[table.QualifiedName()] = table.Schema
		if !in(table.Name, table.Schema) {
			continue
		}
		if namespace.Tables {
			names = append(names, leaf(table.Name))
		}
		for name := range declaredConstraintNames(table, constraints(table)) {
			names = append(names, name)
		}
		names = append(names, declaredMemberNames(table, fields[table.StructName])...)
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

// FieldsByStruct groups fields by the struct each belongs to, in their order,
// for a caller that reads the columns of one table after another: a scan of
// every field for each table grows with the square of the schema.
func FieldsByStruct(fields []schemamodel.Field) map[string][]schemamodel.Field {
	grouped := make(map[string][]schemamodel.Field)
	for _, field := range fields {
		grouped[field.StructName] = append(grouped[field.StructName], field)
	}
	return grouped
}

// HeldFeatureObjects is the [HeldNamesBesideChecks] of a database that holds
// Objects and keeps Context beside them, compared on Dialect with a
// declaration whose coverage is Declared: the names its feature objects hold
// in the object namespace of a schema ([FeatureNamesBesideChecks]) past the
// plan.
//
// A holder among Objects whose absence the declaration knows
// ([schemaext.Complete] or [schemaext.Absent]) is dropped by the plan, ahead
// of a constraint that takes its name, so its name is free for the constraint
// and the next plan derives the same one. Any other holder among Objects
// stays: one the declaration describes is named there too, and the plan keeps
// one a source cannot describe, such as a security policy beside a SQL schema
// file. Every holder in Context stays, because the comparison does not read
// it: the planning context of the read ([ptah.run/catalog.Database.PlanningContextObjects]),
// which holds a holder a selection hides and a security policy the read
// records without describing it.
//
// OutOfScope names the objects a selection took out of the compared
// database that hold a name in that namespace
// ([catalog.Database.NamesOutOfScope]), tables, views, routines, sequences,
// triggers and the constraints of tables the selection hides among them. The
// plan changes none of them, so each stays too.
type HeldFeatureObjects struct {
	Objects    schemaext.Objects
	Context    schemaext.Objects
	OutOfScope []catalog.ObjectName
	Declared   schemaext.Coverage
	Dialect    string
}

// HeldIn is the [HeldFeatureObjects] of database, compared on dialect with a
// declaration whose coverage is declared. A nil database holds none.
func HeldIn(database *catalog.Database, declared schemaext.Coverage, dialect string) HeldFeatureObjects {
	if database == nil {
		return HeldFeatureObjects{Declared: declared, Dialect: dialect}
	}
	return HeldFeatureObjects{
		Objects: database.FeatureObjects, Context: database.PlanningContextObjects, OutOfScope: database.NamesOutOfScope,
		Declared: declared, Dialect: dialect,
	}
}

// HeldNamesBesideChecks returns the names the feature objects that stay past
// the plan, and the objects out of scope, hold in the object namespace of
// schema.
func (h HeldFeatureObjects) HeldNamesBesideChecks(schema string) []string {
	kept := schemaext.SchemaNames(h.Context)
	for _, ref := range schemaext.SchemaNames(h.Objects) {
		if !h.dropped(ref) {
			kept = append(kept, ref)
		}
	}
	names := namesInSchema(kept, schema, h.Dialect)
	if !describe(h.Dialect).objectNamespace.Constraints {
		return names
	}
	defaultSchema := identifier.ForDialect(h.Dialect).DefaultSchema
	for _, held := range h.OutOfScope {
		if sameObjectSchema(held.Schema, schema, defaultSchema) {
			names = append(names, held.Name)
		}
	}
	return names
}

// dropped reports whether the plan drops the holder ref the read described:
// the declaration knows its absence.
func (h HeldFeatureObjects) dropped(ref objectidentity.ID) bool {
	switch h.Declared.Lookup(schemaext.Kind(ref.Kind), ref).State {
	case schemaext.Complete, schemaext.Absent:
		return true
	default:
		return false
	}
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
	return namesInSchema(schemaext.SchemaNames(objects), schema, dialect)
}

// namesInSchema answers the names of refs in the object namespace of schema
// on dialect, as [FeatureNamesBesideChecks] says.
func namesInSchema(refs []objectidentity.ID, schema, dialect string) []string {
	if !describe(dialect).objectNamespace.Constraints {
		return nil
	}
	defaultSchema := identifier.ForDialect(dialect).DefaultSchema
	var names []string
	for _, ref := range refs {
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
