package mysql

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/planner/keyrelease"
	"ptah.run/internal/sqlident"
	"ptah.run/internal/storedexpr"
)

// indexExpressionsHoldTypes holds each descriptor's
// Columns.IndexExpressionHoldsType.
var indexExpressionsHoldTypes = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Columns.IndexExpressionHoldsType
})

// indexesUnderTypeChanges answers the indexes diff removes or replaces that hold
// the type of a column the plan changes, where the server keeps the type while
// an index has an expression over the column
// ([descriptor.Columns.IndexExpressionHoldsType]). Each is dropped ahead of the
// column changes, and a replaced one is created where it is without them.
//
// Any other index stays where it is. The server refuses a type change for the
// rows of the table too, and an index dropped ahead of it, such as one that
// enforces a UNIQUE, is then gone until the change passes. An index whose keys
// no read states ([difftypes.TableDiff.Current]) stays as well.
func (p *Planner) indexesUnderTypeChanges(diff *difftypes.SchemaDiff) keyrelease.Releases {
	if !indexExpressionsHoldTypes.Get(p.targetDialect()) {
		return keyrelease.Releases{}
	}
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	tables := make(map[string]difftypes.TableDiff, len(diff.TablesModified))
	for _, table := range diff.TablesModified {
		tables[semantics.QualifiedTableIdentityKey(table.TableName)] = table
	}
	rebuilt, takenOver := diff.IndexRemovalsRebuiltAsUniqueConstraints(), diff.IndexesTakenOver()
	var released keyrelease.Releases
	for _, ref := range diff.IndexRemovals() {
		_, asConstraint := rebuilt[ref]
		_, over := takenOver[ref]
		if !asConstraint && !over && p.holdsChangedType(tables[semantics.QualifiedTableIdentityKey(ref.TableName)], ref, semantics) {
			released.Indexes = append(released.Indexes, ref)
		}
	}
	return released
}

// holdsChangedType reports that the index ref of table keeps the server from
// changing the type of a column the way table does.
func (p *Planner) holdsChangedType(table difftypes.TableDiff, ref difftypes.IndexRef, semantics identifier.Semantics) bool {
	at := slices.IndexFunc(table.Current.Indexes, func(index catalog.Index) bool {
		return semantics.IndexIdentityKey(index.Name) == semantics.IndexIdentityKey(ref.Name)
	})
	if at < 0 || !isFunctionBased(table.Current.Indexes[at]) {
		return false
	}
	return slices.ContainsFunc(table.ColumnsModified, func(column difftypes.ColumnDiff) bool {
		return column.Changes["type"] != "" && p.keysName(table.Current.Indexes[at], column.ColumnName)
	})
}

// isFunctionBased reports an index with an expression as a key. Measured on
// Oracle Free 23.26, a descending key is one too, and each column the index has
// then keeps its type, those that are a key of their own among them: with an
// index over (a, UPPER(b)) a MODIFY of either answers ORA-30556.
func isFunctionBased(index catalog.Index) bool {
	return slices.ContainsFunc(index.Parts, func(part catalog.IndexPart) bool { return part.Expr != "" || part.StoredExpr != "" || part.Desc })
}

// keysName reports that a key of index is column or an expression over it.
func (p *Planner) keysName(index catalog.Index, column string) bool {
	dialect := p.targetDialect()
	return slices.ContainsFunc(index.Parts, func(part catalog.IndexPart) bool {
		return storedexpr.NamesColumn(part.Expr, column, dialect) || storedexpr.NamesColumn(part.StoredExpr, column, dialect) ||
			part.Name != "" && storedexpr.NamesColumn(sqlident.Quote(dialect, sqlident.StoredName(dialect, part.Name)), column, dialect)
	})
}
