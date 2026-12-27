package mysql

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/planner/keyrelease"
)

// indexExpressionsHoldTypes holds each descriptor's
// Columns.IndexExpressionHoldsType.
var indexExpressionsHoldTypes = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Columns.IndexExpressionHoldsType
})

// indexesUnderTypeChanges answers the indexes diff removes or replaces that have
// an expression as a key, on a table that changes the type of a column, where
// the server keeps the type while an index has an expression over the column
// ([descriptor.Columns.IndexExpressionHoldsType]). Each is dropped ahead of the
// column changes, and a replaced one is created where it is without them. The
// expression may name any column of the table, so the changed one is not looked
// for. An index leaves in the statement of an addition where that takes it over.
//
// A table change can come without what the table holds
// ([difftypes.TableDiff.Current]), as in a rollback, and each removed index of
// the table counts there.
func (p *Planner) indexesUnderTypeChanges(diff *difftypes.SchemaDiff) keyrelease.Releases {
	if !indexExpressionsHoldTypes.Get(p.targetDialect()) {
		return keyrelease.Releases{}
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	changing := make(map[string]difftypes.TableDiff)
	for _, table := range diff.TablesModified {
		if slices.ContainsFunc(table.ColumnsModified, func(column difftypes.ColumnDiff) bool { return column.Changes["type"] != "" }) {
			changing[semantics.QualifiedTableIdentityKey(table.TableName)] = table
		}
	}
	rebuilt, takenOver := diff.IndexRemovalsRebuiltAsUniqueConstraints(), diff.IndexesTakenOver()
	var released keyrelease.Releases
	for _, ref := range diff.IndexRemovals() {
		table, changes := changing[semantics.QualifiedTableIdentityKey(ref.TableName)]
		_, asConstraint := rebuilt[ref]
		_, over := takenOver[ref]
		if changes && !asConstraint && !over && mayHoldExpression(table, ref, semantics) {
			released.Indexes = append(released.Indexes, ref)
		}
	}
	return released
}

// mayHoldExpression reports that the index ref of table has an expression as a
// key, or that nothing says which keys it has.
func mayHoldExpression(table difftypes.TableDiff, ref difftypes.IndexRef, semantics identifier.Semantics) bool {
	at := slices.IndexFunc(table.Current.Indexes, func(index catalog.Index) bool {
		return semantics.IndexIdentityKey(index.Name) == semantics.IndexIdentityKey(ref.Name)
	})
	return at < 0 || slices.ContainsFunc(table.Current.Indexes[at].Parts, func(part catalog.IndexPart) bool { return part.Expr != "" })
}
