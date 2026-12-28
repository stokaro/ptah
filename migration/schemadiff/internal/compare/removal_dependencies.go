package compare

import (
	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
)

// RemovalDependencies preserves the evidence for diff.skip while the catalog
// is still available. A policy can retain tables, columns, or both. The
// unfiltered diff must still plan every requested removal.
func RemovalDependencies(diff *difftypes.SchemaDiff, db *catalog.Database, dialect string, semantics identifier.Semantics, cov Coverage) {
	if len(diff.EnumsRemoved)+len(diff.FunctionsRemoved)+len(diff.SequencesRemoved)+len(diff.FeatureChanges) == 0 {
		return
	}
	var tables, columns []keptTable
	for _, drop := range diff.TablesRemoved {
		if drop.Current.HasTable() {
			tables = append(tables, keptTable{table: drop.Current.Table, name: drop.Name})
		}
	}
	for _, modified := range diff.TablesModified {
		if len(modified.ColumnsRemoved) == 0 || !modified.Current.HasTable() {
			continue
		}
		removed := make(map[string]bool, len(modified.ColumnsRemoved))
		for _, field := range modified.ColumnsRemoved {
			removed[semantics.ColumnIdentityKey(field.Name)] = true
		}
		current := modified.Current.Table
		subset := current
		subset.Columns = nil
		for _, column := range current.Columns {
			if removed[semantics.ColumnIdentityKey(column.Name)] {
				subset.Columns = append(subset.Columns, column)
			}
		}
		columns = append(columns, keptTable{table: subset, name: modified.TableName, columnsOnly: true})
	}
	if len(tables) > 0 {
		needs := neededByKept(nil, db, tables, nil, dialect, semantics, cov)
		diff.RemovedTableNeeds = needs.objects(db, semantics, tables, diff.FeatureChanges)
	}
	if len(columns) > 0 {
		needs := neededByKept(nil, db, columns, nil, dialect, semantics, cov)
		diff.RemovedColumnNeeds = needs.objects(db, semantics, columns, diff.FeatureChanges)
	}
}

func (n keptNeeds) objects(db *catalog.Database, semantics identifier.Semantics, owners []keptTable, changes []schemaext.ChangeRecord) []catalog.DependencyObject {
	var result []catalog.DependencyObject
	for _, function := range db.Functions {
		if n.function(function, semantics) {
			ref := catalog.DependencyObject{Kind: catalog.DependencyFunction, Schema: function.Schema, Name: function.Name}
			if function.IdentityArguments != nil {
				ref.Arguments = *function.IdentityArguments
			}
			result = append(result, ref)
		}
	}
	for _, sequence := range db.Sequences {
		if _, ok := n.sequences[objectKey(semantics, sequence.Schema, sequence.Name)]; ok {
			result = append(result, catalog.DependencyObject{Kind: catalog.DependencySequence, Schema: sequence.Schema, Name: sequence.Name})
		}
	}
	for _, enum := range db.Enums {
		schema, name := enumParts(enum.Schema, enum.Name)
		if _, ok := n.types[objectKey(semantics, schema, name)]; ok {
			result = append(result, catalog.DependencyObject{Kind: catalog.DependencyType, Schema: schema, Name: name})
		}
	}
	var refs schemaext.DeclarationReferences
	for _, defined := range definedTypes(db.FeatureObjects) {
		if _, ok := n.domains[defined.ref.Key()]; ok {
			refs.Types = append(refs.Types, defined.References...)
			result = append(result, catalog.DependencyObject{
				Kind: catalog.DependencyType, Schema: defined.ID.Schema.Source, Name: defined.ID.Name.Source,
			})
		}
	}
	return append(result, retainedExtensions(db, owners, changes, refs, semantics)...)
}

// The owner resolves its members from the observed installation. A retained
// extension also needs its prerequisites, even if none of its columns
// mentions them directly.
func retainedExtensions(db *catalog.Database, owners []keptTable, changes []schemaext.ChangeRecord, refs schemaext.DeclarationReferences, semantics identifier.Semantics) []catalog.DependencyObject {
	if !slices.ContainsFunc(changes, isExtensionRemoval) {
		return nil
	}
	var queue []string
	for _, owner := range owners {
		for _, column := range owner.table.Columns {
			refs.Types = append(refs.Types, column.RawType())
			if column.ColumnDefault != nil {
				refs.Expressions = append(refs.Expressions, *column.ColumnDefault)
			}
			if column.GeneratedExpression != nil {
				refs.Expressions = append(refs.Expressions, *column.GeneratedExpression)
			}
		}
		if !owner.columnsOnly {
			queue = append(queue, indexExtensions(db, owner, semantics)...)
		}
	}
	required := make(map[string][]string)
	for _, change := range changes {
		source, ok := change.Value.(schemaext.ExtensionDependency)
		if !ok || !schemaext.RemovesState(change.Value) {
			continue
		}
		name := change.Subject.Name.Source
		used, prerequisites := source.ExtensionDependency(refs)
		required[name] = prerequisites
		if used {
			queue = append(queue, name)
		}
	}
	var result []catalog.DependencyObject
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if prerequisites, ok := required[name]; ok {
			delete(required, name)
			result = append(result, catalog.DependencyObject{Kind: catalog.DependencyExtension, Name: name})
			queue = append(queue, prerequisites...)
		}
	}
	return result
}

func indexExtensions(db *catalog.Database, owner keptTable, semantics identifier.Semantics) []string {
	var names []string
	key := semantics.QualifiedTableIdentityKey
	for _, index := range db.Indexes {
		if len(index.Requires) == 0 || key(catalog.QualifyTableName(index.Schema, index.TableName)) != key(owner.name) {
			continue
		}
		for _, ref := range index.Requires {
			if ref.Kind == objectidentity.KindExtension {
				names = append(names, ref.Name.Source)
			}
		}
	}
	return names
}

func isExtensionRemoval(change schemaext.ChangeRecord) bool {
	_, ok := change.Value.(schemaext.ExtensionDependency)
	return ok && schemaext.RemovesState(change.Value)
}
