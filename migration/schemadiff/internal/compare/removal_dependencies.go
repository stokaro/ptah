package compare

import (
	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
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
		subset := catalog.Table{Schema: current.Schema, Name: current.Name}
		for _, column := range current.Columns {
			if removed[semantics.ColumnIdentityKey(column.Name)] {
				subset.Columns = append(subset.Columns, column)
			}
		}
		columns = append(columns, keptTable{table: subset, name: modified.TableName})
	}
	if len(tables) > 0 {
		needs := neededByKept(nil, db, tables, nil, dialect, semantics, cov)
		diff.RemovedTableNeeds = needs.objects(db, semantics)
	}
	if len(columns) > 0 {
		// A recorded table edge covers all its columns and triggers. For a
		// subset, walk only the retained fields and their expressions.
		scoped := &catalog.Database{
			Enums: db.Enums, Functions: db.Functions, Sequences: db.Sequences,
			FeatureObjects: db.FeatureObjects,
		}
		needs := neededByKept(nil, scoped, columns, nil, dialect, semantics, cov)
		diff.RemovedColumnNeeds = needs.objects(scoped, semantics)
	}
}

func (n keptNeeds) objects(db *catalog.Database, semantics identifier.Semantics) []catalog.DependencyObject {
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
	for _, defined := range definedTypes(db.FeatureObjects) {
		if _, ok := n.domains[defined.ref.Key()]; ok {
			result = append(result, catalog.DependencyObject{
				Kind: catalog.DependencyType, Schema: defined.ID.Schema.Source, Name: defined.ID.Name.Source,
			})
		}
	}
	return result
}
