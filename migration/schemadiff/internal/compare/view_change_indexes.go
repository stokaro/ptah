package compare

import (
	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexscope"
)

// IndexesOfChangedViews drops and creates again every index the declaration
// and the catalog agree on, on a view whose query diff changes, where
// dialect's statement that changes a view's query drops the view's indexes
// ([descriptor.Comparison.ViewChangeDropsIndexes]). It runs after the views
// are compared, and leaves an index the comparison already adds or drops as
// it is.
//
// Kept, the index is gone once the plan has changed the view, and nothing
// creates it again: measured on SQL Server 2025 (17.0.5065.9), CREATE OR
// ALTER VIEW on a view with a unique clustered and a nonclustered index leaves
// sys.indexes with no row for the view. Recorded as a removal and an
// addition, the index is dropped ahead of the change and created after it,
// and a rollback, which changes the query back, does the same.
func IndexesOfChangedViews(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	dialect string,
	semantics identifier.Semantics,
) {
	if !comparisonOf(dialect).ViewChangeDropsIndexes || len(diff.ViewsModified) == 0 {
		return
	}
	changed := make(map[string]bool, len(diff.ViewsModified))
	for _, view := range diff.ViewsModified {
		changed[semantics.QualifiedTableIdentityKey(view.ViewName)] = true
	}
	planned := make(map[difftypes.IndexRef]bool, len(diff.IndexesAdded)+len(diff.IndexesRemoved))
	for _, change := range diff.IndexesAdded {
		planned[indexscope.IdentityKeyWithSemantics(semantics, difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName})] = true
	}
	for _, ref := range diff.IndexesRemoved {
		planned[indexscope.IdentityKeyWithSemantics(semantics, ref)] = true
	}
	declared, _ := collectGeneratedIndexes(desired, semantics)
	held := collectDatabaseIndexes(database, dialect, semantics, declared, constraintOwnedIndexes{})
	replaced := false
	for identity, entry := range declared {
		current, found := held[identity]
		if !found || planned[identity] || !changed[semantics.QualifiedTableIdentityKey(entry.ref.TableName)] {
			continue
		}
		appendIndexAddition(diff, entry)
		appendIndexRemoval(diff, current)
		diff.Matched.Indexes--
		replaced = true
	}
	if replaced {
		diff.SetIndexAdditions(diff.IndexesAdded)
		diff.SetIndexRemovals(diff.IndexRemovals())
	}
}
