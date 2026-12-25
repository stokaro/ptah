package mysql

import (
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/planner/columnchange"
	"ptah.run/internal/planner/keyrelease"
)

// behindTheirKeys splits off the changes of table that make a column TEXT, BLOB or JSON while a
// key the plan drops later lists the column. Both servers answer 1170 to such a change, and MySQL
// 3152 where the type is JSON, so it goes behind the removals of the plan. The change stays with
// the others where released drops the key ahead of them, and where a key the plan adds lists the
// column: that key can need the new type.
//
// The rollback of a table that changes a key can come without what the table holds
// ([difftypes.TableDiff.Current]). The removal of an index states no columns, so there every index
// the plan drops from the table counts as one over the column.
func (p *Planner) behindTheirKeys(
	diff *difftypes.SchemaDiff,
	table difftypes.TableDiff,
	keys autoIncrementKeys,
	released keyrelease.Releases,
) (now, later difftypes.TableDiff) {
	now, later = table, table
	later.ColumnsModified = nil
	if !p.isMySQLFamily() {
		return now, later
	}
	ahead := keys.releasedAhead(released)
	held := keys.keysOf(diff, &table)
	dropsAnUnreadIndex := !table.Current.HasTable() && slices.ContainsFunc(diff.IndexRemovals(), func(ref difftypes.IndexRef) bool {
		return keys.tableKey(ref.TableName) == keys.tableKey(table.TableName) && !ahead(currentKey{ref: ref})
	})
	waits := func(column difftypes.ColumnDiff) bool {
		return becomesLong(column) && !keys.addsAKeyOver(diff, table.TableName, column.ColumnName) &&
			(dropsAnUnreadIndex || slices.ContainsFunc(held, func(key currentKey) bool {
				return keys.lists(key.columns, column.ColumnName) && keys.leaves(diff, &table, key) && !ahead(key)
			}))
	}
	now.ColumnsModified = slices.DeleteFunc(slices.Clone(table.ColumnsModified), waits)
	for _, column := range table.ColumnsModified {
		if waits(column) {
			later.ColumnsModified = append(later.ColumnsModified, column)
		}
	}
	return now, later
}

// becomesLong reports a change that gives a column a type no key holds whole.
func becomesLong(column difftypes.ColumnDiff) bool {
	_, changes := column.Changes["type"]
	return changes && mysqlindex.HoldsNoWhole(column.Desired.Type) && !mysqlindex.HoldsNoWhole(columnchange.PreviousType(column))
}

// addsAKeyOver reports a key or an index diff adds to table that lists column.
func (k autoIncrementKeys) addsAKeyOver(diff *difftypes.SchemaDiff, table, column string) bool {
	return slices.ContainsFunc(diff.IndexesAdded, func(change difftypes.IndexChange) bool {
		return k.tableKey(change.TableName) == k.tableKey(table) && k.lists(columnsOfIndex(change.Index), column)
	}) || slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return k.tableKey(add.TableName) == k.tableKey(table) && k.lists(add.Columns, column)
	})
}

// changeColumnsBehindTheirKeys writes the changes [Planner.behindTheirKeys] split off.
func (p *Planner) changeColumnsBehindTheirKeys(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	released keyrelease.Releases,
	holders columnKeyHolders,
	taken *takeoverLedger,
	keys autoIncrementKeys,
) ([]ast.Node, error) {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	for _, table := range diff.TablesModified {
		_, later := p.behindTheirKeys(diff, table, keys, released)
		if len(later.ColumnsModified) == 0 {
			continue
		}
		var err error
		if result, err = p.modifyExistingColumns(result, diff, &later, semantics, holders, taken, keys); err != nil {
			return result, err
		}
	}
	return result, nil
}
