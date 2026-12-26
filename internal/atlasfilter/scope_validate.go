package atlasfilter

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/deporder"
)

// scopeDiagnostics collects deduplicated cross-scope dependency violations.
type scopeDiagnostics map[string]struct{}

func (d scopeDiagnostics) addf(format string, args ...any) {
	d[fmt.Sprintf(format, args...)] = struct{}{}
}

func (d scopeDiagnostics) err() error {
	if len(d) == 0 {
		return nil
	}
	return &CrossScopeError{Diagnostics: slices.Sorted(maps.Keys(d))}
}

// validateGeneratedScope refuses projections where a selected desired-state
// object depends on an object the selection dropped: foreign keys to
// unselected tables, functions depending on unselected functions, view,
// materialized view, and trigger bodies referencing unselected relations, and
// column types whose type object was dropped. Only dependencies the selection
// dropped are diagnosed: a reference to an object that was never part of the
// same state behaves exactly as it does without a selection.
//
// A foreign key into a table that projected holds and the exclusion left out
// is not diagnosed. The exclusion keeps such a key out of scope, as it does
// without a positive selection, so the same exclusion gives one answer with
// `--schemas` and without it. Diagnosed, the key a first apply created was
// refused on the next run, which reads it back from the database
// (stokaro/ptah#6851).
//
// A function, a relation in a body, or a type that a project setting leaves
// out is not diagnosed either; see [Scope.ExcludeSources].
func validateGeneratedScope(states scopedStates[schemamodel.Database], selection *scopeSelection) error {
	original, projected, written, final := states.original, states.projected, states.written, states.final
	diagnostics := make(scopeDiagnostics)
	keptByStruct := generatedTableByStruct(final.Tables)

	validateGeneratedForeignKeys(original, keptByStruct, generatedTables{
		original:  newGeneratedRelations(original, selection.names),
		projected: newGeneratedRelations(projected, selection.names),
		final:     newGeneratedRelations(final, selection.names),
	}, diagnostics)
	validateGeneratedFunctions(original, written, final, diagnostics)
	validateGeneratedBodies(original, written, final, diagnostics)
	validateGeneratedTypes(original, written, final, selection, diagnostics)
	return diagnostics.err()
}

// generatedTables are the relations of a generated state, of its projection
// before the exclusion, and of the final result.
type generatedTables struct {
	original, projected, final generatedRelations
}

func validateGeneratedForeignKeys(
	original *schemamodel.Database,
	keptByStruct map[string]schemamodel.Table,
	tables generatedTables,
	diagnostics scopeDiagnostics,
) {
	for _, field := range original.Fields {
		owner, ok := keptByStruct[field.StructName]
		if !ok || field.Foreign == "" {
			continue
		}
		reportGeneratedTableDependency(tables, owner, foreignReferenceTableName(field.Foreign), diagnostics)
	}
	for _, embedded := range original.EmbeddedFields {
		owner, ok := keptByStruct[embedded.StructName]
		if !ok || embedded.Mode != "relation" || embedded.Ref == "" {
			continue
		}
		reportGeneratedTableDependency(tables, owner, foreignReferenceTableName(embedded.Ref), diagnostics)
	}
	for _, constraint := range original.Constraints {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") || constraint.ForeignTable == "" {
			continue
		}
		owner := tables.original.owner(constraint.StructName, constraint.Table)
		if owner.kind != declaredTable || !tables.final.declares(owner.table) {
			continue
		}
		reportGeneratedTableDependency(tables, owner.table, constraint.ForeignTable, diagnostics)
	}
}

// reportGeneratedTableDependency records a diagnostic when reference names a
// table that exists in the original schema but was dropped by the positive
// selection. A table projected holds was dropped by the exclusion alone.
func reportGeneratedTableDependency(
	tables generatedTables,
	owner schemamodel.Table,
	reference string,
	diagnostics scopeDiagnostics,
) {
	if tables.final.named(reference).kind == declaredTable || tables.projected.named(reference).kind == declaredTable {
		return
	}
	if dropped := tables.original.named(reference); dropped.kind == declaredTable {
		diagnostics.addf("table %q depends on table %q via a foreign key, but %q is not selected",
			owner.QualifiedName(), dropped.table.QualifiedName(), dropped.table.QualifiedName())
	}
}

func validateGeneratedFunctions(original, written, final *schemamodel.Database, diagnostics scopeDiagnostics) {
	keptFunctions := make(map[string]struct{}, len(written.Functions))
	for _, function := range written.Functions {
		keptFunctions[function.Name] = struct{}{}
	}
	originalFunctions := make(map[string]struct{}, len(original.Functions))
	for _, function := range original.Functions {
		originalFunctions[function.Name] = struct{}{}
	}
	for _, function := range final.Functions {
		for _, dependency := range original.FunctionDependencies[function.Name] {
			_, existed := originalFunctions[dependency]
			_, kept := keptFunctions[dependency]
			if existed && !kept {
				diagnostics.addf("function %q depends on function %q, but %q is not selected",
					function.Name, dependency, dependency)
			}
		}
	}
}

// validateGeneratedBodies checks view, materialized view, and trigger bodies
// of the selection for references to relations the selection dropped. Bodies
// are free SQL, so the check is a conservative identifier scan.
func validateGeneratedBodies(original, written, final *schemamodel.Database, diagnostics scopeDiagnostics) {
	dropped := droppedGeneratedRelations(original, written)
	for _, view := range final.Views {
		reportBodyReferences("view", view.Name, view.Body, dropped, diagnostics)
	}
	for _, view := range final.MaterializedViews {
		reportBodyReferences("materialized view", view.Name, view.Body, dropped, diagnostics)
	}
	for _, trigger := range final.Triggers {
		reportBodyReferences("trigger", trigger.Name, trigger.Body, dropped, diagnostics)
	}
}

// droppedGeneratedRelations maps display names of tables, views, and
// materialized views that the selection dropped, keyed by the bare name the
// identifier scan looks for.
func droppedGeneratedRelations(original, written *schemamodel.Database) map[string]string {
	kept := make(map[string]struct{})
	for _, table := range written.Tables {
		kept[table.Name] = struct{}{}
	}
	for _, view := range written.Views {
		_, name := splitQualified(view.Name)
		kept[name] = struct{}{}
	}
	for _, view := range written.MaterializedViews {
		_, name := splitQualified(view.Name)
		kept[name] = struct{}{}
	}

	dropped := make(map[string]string)
	record := func(bare, display string) {
		if _, ok := kept[bare]; !ok && bare != "" {
			dropped[bare] = display
		}
	}
	for _, table := range original.Tables {
		record(table.Name, table.QualifiedName())
	}
	for _, view := range original.Views {
		_, name := splitQualified(view.Name)
		record(name, view.Name)
	}
	for _, view := range original.MaterializedViews {
		_, name := splitQualified(view.Name)
		record(name, view.Name)
	}
	return dropped
}

func reportBodyReferences(
	kind, name, body string,
	dropped map[string]string,
	diagnostics scopeDiagnostics,
) {
	for bare, display := range dropped {
		if deporder.ReferencesIdentifier(body, bare) {
			diagnostics.addf("%s %q references %q, but %q is not selected", kind, name, display, display)
		}
	}
}

// validateGeneratedTypes refuses projections whose kept columns use a type
// object (enum, domain, composite type, range) that the selection dropped.
func validateGeneratedTypes(
	original, written, final *schemamodel.Database,
	selection *scopeSelection,
	diagnostics scopeDiagnostics,
) {
	referenced := generatedFieldTypeSet(final.Fields)
	report := func(kind, schema, name string) {
		if typeNameReferenced(referenced, schema, name) {
			display := catalog.QualifyTableName(selection.effectiveSchema(schema), name)
			diagnostics.addf("selected tables use %s %q, but %q is not selected", kind, display, display)
		}
	}
	for _, enum := range original.Enums {
		schema, name := enumIdentity(enum.Schema, enum.Name)
		if !generatedEnumKept(written.Enums, schema, name) {
			report("enum", schema, name)
		}
	}
	reportDroppedOwnerTypes(original.FeatureObjects, written.FeatureObjects, report)
}

func generatedEnumKept(enums []schemamodel.Enum, schema, name string) bool {
	for _, enum := range enums {
		keptSchema, keptName := enumIdentity(enum.Schema, enum.Name)
		if keptSchema == schema && keptName == name {
			return true
		}
	}
	return false
}

// validateDatabaseScope refuses projections where a selected introspected
// table has a foreign key to a table the positive selection dropped, or where
// kept columns use a type object the selection dropped. A key into a table the
// exclusion alone left out is kept out of scope, and so is a type a project
// setting leaves out, as [validateGeneratedScope] says.
func validateDatabaseScope(states scopedStates[catalog.Database], selection *scopeSelection) error {
	original, projected, final := states.original, states.projected, states.final
	diagnostics := make(scopeDiagnostics)
	kept := make(map[tableIdentity]struct{}, len(final.Tables))
	for _, table := range final.Tables {
		kept[selection.tableIdentity(table.Schema, table.Name)] = struct{}{}
	}
	selected := make(map[tableIdentity]struct{}, len(projected.Tables))
	for _, table := range projected.Tables {
		selected[selection.tableIdentity(table.Schema, table.Name)] = struct{}{}
	}
	existed := make(map[tableIdentity]struct{}, len(original.Tables))
	for _, table := range original.Tables {
		existed[selection.tableIdentity(table.Schema, table.Name)] = struct{}{}
	}

	for _, constraint := range original.Constraints {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") {
			continue
		}
		owner := selection.tableID(constraint.Schema, constraint.TableName)
		foreign := selection.tableID(foreignSchemaOrLocal(constraint), derefString(constraint.ForeignTable))
		if foreign.Name.Empty() {
			continue
		}
		_, ownerKept := kept[owner.Key()]
		_, foreignKept := kept[foreign.Key()]
		_, foreignExisted := existed[foreign.Key()]
		_, foreignSelected := selected[foreign.Key()]
		if ownerKept && foreignExisted && !foreignKept && !foreignSelected {
			ownerName := catalog.QualifyTableName(owner.Schema.Source, owner.Name.Source)
			foreignName := catalog.QualifyTableName(foreign.Schema.Source, foreign.Name.Source)
			diagnostics.addf("table %q depends on table %q via a foreign key, but %q is not selected",
				ownerName, foreignName, foreignName)
		}
	}
	validateDatabaseTypes(original, states.written, final, selection, diagnostics)
	return diagnostics.err()
}

// validateDatabaseTypes refuses projections whose kept columns reference an
// introspected type object the selection dropped.
func validateDatabaseTypes(
	original, written, final *catalog.Database,
	selection *scopeSelection,
	diagnostics scopeDiagnostics,
) {
	referenced := databaseColumnTypeSet(final.Tables)
	report := func(kind, schema, name string) {
		if typeNameReferenced(referenced, schema, name) {
			display := catalog.QualifyTableName(selection.effectiveSchema(schema), name)
			diagnostics.addf("selected tables use %s %q, but %q is not selected", kind, display, display)
		}
	}
	for _, enum := range original.Enums {
		if !databaseEnumKept(written.Enums, enum.Schema, enum.Name) {
			report("enum", enum.Schema, enum.Name)
		}
	}
	// The kinds validateGeneratedTypes asks about. A type the selection
	// dropped while a kept column still uses it described a table the
	// description cannot create.
	reportDroppedOwnerTypes(original.FeatureObjects, written.FeatureObjects, report)
}

func databaseEnumKept(enums []catalog.Enum, schema, name string) bool {
	for _, enum := range enums {
		if enum.Schema == schema && enum.Name == name {
			return true
		}
	}
	return false
}
