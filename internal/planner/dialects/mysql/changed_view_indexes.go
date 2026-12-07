package mysql

import (
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/internal/descriptortable"
)

// viewChangesDropIndexes holds each descriptor's
// Comparison.ViewChangeDropsIndexes.
var viewChangesDropIndexes = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Comparison.ViewChangeDropsIndexes
})

// droppedByViewChange reports whether ref is an index of a view diff changes
// the query of, where that change drops the view's indexes
// ([descriptor.Comparison.ViewChangeDropsIndexes]). The plan writes no DROP
// INDEX for one: the view's indexes are gone once CREATE OR ALTER VIEW has
// run, and SQL Server 2025 (17.0.5065.9) answers Msg 3701 to a DROP INDEX
// after it. The comparison records such an index as a removal and an
// addition, so the plan creates it again after the change, and so does a
// rollback.
func (p *Planner) droppedByViewChange(diff *difftypes.SchemaDiff, ref difftypes.IndexRef) bool {
	if !viewChangesDropIndexes.Get(p.targetDialect()) {
		return false
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	table := semantics.QualifiedTableIdentityKey(ref.TableName)
	for _, view := range diff.ViewsModified {
		if semantics.QualifiedTableIdentityKey(view.ViewName) == table {
			return true
		}
	}
	return false
}
