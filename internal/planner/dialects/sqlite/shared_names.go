package sqlite

import (
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/tableref"
)

// SQLite creates a view in the table namespace. Keep its CREATE and
// subsequent triggers after the ordered drops of the old tables so child
// tables can release their foreign keys before their parents disappear.
func tablesBecomingViews(diff *difftypes.SchemaDiff, s identifier.Semantics) bool {
	names := diff.TablesRemoved.Names()
	for _, v := range diff.ViewsAdded {
		if objectlookup.Contains(names, v.Name, s) {
			return true
		}
	}
	return false
}

// A table rebuild recreates its indexes and triggers inside the rebuild.
// Release names that move to such tables before the first rebuild, including
// both halves of a swap. Keep the original diff intact for reversal.
func freeRebuildNames(diff *difftypes.SchemaDiff, r tableRebuilds) ([]ast.Node, difftypes.SchemaDiff) {
	pending := *diff
	var early []ast.Node
	tables := diff.TablesAdded.Names()
	pending.ViewsRemoved = nil
	for _, v := range diff.ViewsRemoved {
		if objectlookup.Contains(tables, v.Name, r.semantics) {
			early = append(early, ast.NewDropView(v.Name).SetIfExists())
		} else {
			pending.ViewsRemoved = append(pending.ViewsRemoved, v)
		}
	}
	removals := indexscope.NewConflictSetWithSemantics(r.semantics, diff.IndexRemovals())
	for _, ref := range diff.IndexAdditions() {
		if !r.contains(ref.TableName) {
			continue
		}
		for old := range removals.Matches(ref) {
			if r.semantics.QualifiedTableIdentityKey(old.TableName) != r.semantics.QualifiedTableIdentityKey(ref.TableName) {
				early = append(early, ast.NewDropIndex(old.Name).SetTable(old.TableName).SetIfExists())
			}
		}
	}
	wanted := make(map[string]bool)
	for _, add := range diff.TriggersAdded {
		if r.contains(add.TableName) {
			wanted[objectNameKey(add.TriggerName, add.TableName, r.semantics)] = true
		}
	}
	pending.TriggersRemoved = nil
	for _, old := range diff.TriggersRemoved {
		if wanted[objectNameKey(old.TriggerName, old.TableName, r.semantics)] {
			early = append(early, ast.NewDropTrigger(old.TriggerName, old.TableName).SetIfExists())
		} else {
			pending.TriggersRemoved = append(pending.TriggersRemoved, old)
		}
	}
	return early, pending
}

// Tables, views and indexes share SQLite's namespace, including objects a
// selector keeps outside the diff and names still held until a later DROP.
func rebuildNames(diff *difftypes.SchemaDiff, s identifier.Semantics) map[string]bool {
	taken := make(map[string]bool)
	reserve := func(name string) { taken[s.QualifiedTableIdentityKey(name)] = true }
	for _, t := range diff.DeclaredTables {
		reserve(t.QualifiedName())
	}
	for _, t := range diff.TablesRemoved {
		reserve(t.Name)
		for _, idx := range t.Current.Indexes {
			reserve(tableref.CanonicalExact(idx.Schema, idx.Name))
		}
	}
	for _, v := range diff.DeclaredViewLikes.Views {
		reserve(v.Name)
	}
	for _, v := range diff.ViewsRemoved {
		reserve(v.Name)
	}
	for _, i := range diff.DeclaredIndexes {
		taken[objectNameKey(i.Index.Name, i.TableName, s)] = true
	}
	for _, i := range diff.IndexRemovals() {
		taken[objectNameKey(i.Name, i.TableName, s)] = true
	}
	for _, table := range diff.CurrentTablesOutOfScope {
		reserve(table)
	}
	for _, t := range diff.CurrentOutOfScope.Tables {
		reserve(t.QualifiedName())
	}
	for _, v := range diff.CurrentOutOfScope.Views {
		reserve(tableref.CanonicalExact(v.Schema, v.Name))
	}
	for _, i := range diff.CurrentOutOfScope.Indexes {
		reserve(tableref.CanonicalExact(i.Schema, i.Name))
	}
	if diff.TablePreparation != nil {
		for _, t := range diff.TablePreparation.Prepared {
			reserve(t.Current.Table.QualifiedName())
			for _, i := range t.Current.Indexes {
				reserve(tableref.CanonicalExact(i.Schema, i.Name))
			}
		}
	}
	return taken
}
