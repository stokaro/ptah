package mysql

import (
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/planner/columnchange"
	"ptah.run/internal/planner/constraintplan"
	"ptah.run/internal/planner/keyrelease"
)

// behindTheirKeys splits off the changes of table that make a column TEXT, BLOB or JSON while a
// key the plan drops later lists the column, so that they go behind the removals of the plan.
//
// Measured on MySQL 8.4, the server answers 1170 to such a change under any key, or 3152 where
// the type is JSON. MariaDB 11.8 answers 1170 under a primary key and 1071 under an index over
// more columns, and takes the change under any other key.
//
// The change stays with the others where released drops the key ahead of them, and where a key
// the plan adds lists the column: that key can need the new type. It stays there too where the
// column gives up AUTO_INCREMENT. Another column can take the counter only behind that, and the
// statement drops the key with it; see [Planner.holdAutoIncrementKeys].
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
		return becomesLong(column) && !stopsCounting(column) && !keys.addsAKeyOver(diff, table.TableName, column.ColumnName) &&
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

// releaseIncompatibleIndexes frees a column from a removed spatial or
// full-text index and from an index that cannot hold its new width or type.
// The replacement is created after the type change using the regular index
// phase. An index still needed by a foreign key or counter keeps its ordering.
func (p *Planner) releaseIncompatibleIndexes(diff *difftypes.SchemaDiff, droppedKeys constraintplan.Drops, keys autoIncrementKeys) keyrelease.Releases {
	if !p.isMySQLFamily() {
		return keyrelease.Releases{}
	}
	var release keyrelease.Releases
	removed := indexscope.NewConflictSetWithSemantics(keys.semantics, diff.IndexRemovals())
	taken := diff.IndexesTakenOver()
	for _, table := range diff.TablesModified {
		for _, index := range table.Current.Indexes {
			ref := difftypes.IndexRef{Name: index.Name, TableName: table.TableName}
			if _, handled := taken[ref]; handled || !removed.Contains(ref) || index.IsPrimary || indexHeldByForeignKey(diff, index, droppedKeys, keys) || indexHoldsCounter(diff, table, index, keys) {
				continue
			}
			if slices.ContainsFunc(table.ColumnsModified, func(column difftypes.ColumnDiff) bool {
				return keys.lists(index.Columns, column.ColumnName) && indexRejectsColumnChange(diff, table.TableName, index, column, keys)
			}) {
				release.Indexes = append(release.Indexes, slices.Collect(removed.Matches(ref))...)
			}
		}
	}
	return release
}

func indexRejectsColumnChange(diff *difftypes.SchemaDiff, table string, index catalog.Index, column difftypes.ColumnDiff, keys autoIncrementKeys) bool {
	_, typeChanges := column.Changes["type"]
	_, nullableChanges := column.Changes["nullable"]
	switch mysqlindex.KindOf(index.Method) {
	case mysqlindex.Spatial:
		return typeChanges || nullableChanges
	case mysqlindex.FullText:
		return typeChanges
	}
	if typeChanges && largeVarchar(column.Desired.Type) {
		return true
	}
	return becomesLong(column) && keys.addsAKeyOver(diff, table, column.ColumnName)
}

func largeVarchar(dataType string) bool {
	base, width, _ := strings.Cut(strings.ToLower(dataType), "(")
	if base != "varchar" && base != "varbinary" {
		return false
	}
	width, _, _ = strings.Cut(width, ")")
	length, err := strconv.Atoi(strings.TrimSpace(width))
	return err == nil && length > 768
}

func indexHeldByForeignKey(diff *difftypes.SchemaDiff, index catalog.Index, dropped constraintplan.Drops, keys autoIncrementKeys) bool {
	onTable := keys.tableKey(index.QualifiedTableName())
	covers := func(table string, columns []string) bool {
		return keys.tableKey(table) == onTable && len(columns) > 0 && len(columns) <= len(index.Columns) &&
			slices.EqualFunc(columns, index.Columns[:len(columns)], keys.sameColumn)
	}
	return slices.ContainsFunc(diff.DeclaredForeignKeys, func(fk difftypes.ForeignKeyDeclaration) bool {
		released := dropped.Has(constraintscope.Identity(keys.semantics, fk.TableName, fk.Name), "FOREIGN KEY")
		columns := fk.ForeignColumns
		if len(columns) == 0 && fk.ForeignColumn != "" {
			columns = []string{fk.ForeignColumn}
		}
		return !released && (covers(fk.TableName, fk.Columns) || covers(fk.ForeignTable, columns))
	}) || slices.ContainsFunc(diff.CurrentOutOfScope.Constraints, func(fk catalog.Constraint) bool {
		return fk.Type == "FOREIGN KEY" && (covers(fk.QualifiedTableName(), fk.ColumnNamesOrDefault()) ||
			covers(fk.QualifiedForeignTableName(), fk.ForeignColumnsOrDefault()))
	})
}

func indexHoldsCounter(diff *difftypes.SchemaDiff, table difftypes.TableDiff, index catalog.Index, keys autoIncrementKeys) bool {
	return len(index.Columns) > 0 && slices.ContainsFunc(table.Current.Table.Columns, func(column catalog.Column) bool {
		return column.IsAutoIncrement && keys.sameColumn(column.Name, index.Columns[0]) && !keys.keepsAKey(diff, &table, column.Name)
	})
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

// holdBehindTheirKeys records in keys the statements of the changes of table, the ones
// [Planner.behindTheirKeys] split off.
func (p *Planner) holdBehindTheirKeys(
	diff *difftypes.SchemaDiff,
	table *difftypes.TableDiff,
	semantics identifier.Semantics,
	holders columnKeyHolders,
	taken *takeoverLedger,
	keys autoIncrementKeys,
) error {
	if len(table.ColumnsModified) == 0 {
		return nil
	}
	nodes, err := p.modifyExistingColumns(nil, diff, table, semantics, holders, taken, keys)
	keys.behindKeys[keys.tableKey(table.TableName)] = nodes
	return err
}

// changesBehindKeys answers the statements [Planner.holdBehindTheirKeys] recorded, in the order
// of the tables of diff.
func (k autoIncrementKeys) changesBehindKeys(diff *difftypes.SchemaDiff) []ast.Node {
	var nodes []ast.Node
	for i := range diff.TablesModified {
		nodes = append(nodes, k.behindKeys[k.tableKey(diff.TablesModified[i].TableName)]...)
	}
	return nodes
}
