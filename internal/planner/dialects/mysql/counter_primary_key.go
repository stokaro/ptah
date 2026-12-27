package mysql

import (
	"maps"
	"slices"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/planner/keyrelease"
)

// counterPrimaryKeyChanges puts an inline primary-key move into the same
// planning form as a table-level replacement. The current PRIMARY KEY does
// not leave merely because MODIFY COLUMN leaves out its inline spelling.
func counterPrimaryKeyChanges(diff *difftypes.SchemaDiff, semantics identifier.Semantics) *difftypes.SchemaDiff {
	next := *diff
	next.TablesModified = slices.Clone(diff.TablesModified)
	next.ConstraintsAdded = slices.Clone(diff.ConstraintsAdded)
	next.ConstraintsRemoved = slices.Clone(diff.ConstraintsRemoved)
	for i, table := range diff.TablesModified {
		if !slices.ContainsFunc(table.ColumnsModified, func(column difftypes.ColumnDiff) bool {
			return gainsAutoIncrementKey(column) || keyrelease.GivesUpAutoIncrementKey(column)
		}) {
			continue
		}
		var held []string
		for _, column := range table.Current.Table.Columns {
			if column.IsPrimaryKey {
				held = append(held, column.Name)
			}
		}
		if len(held) == 0 {
			continue
		}
		if !removesPrimaryKeyOf(&next, table.TableName, semantics) {
			next.ConstraintsRemoved = append(next.ConstraintsRemoved, difftypes.ConstraintRemovalInfo{Name: "PRIMARY", TableName: table.TableName, Type: "PRIMARY KEY", Columns: held})
		}
		table.ColumnsModified = slices.Clone(table.ColumnsModified)
		for j, column := range table.ColumnsModified {
			if !gainsAutoIncrementKey(column) {
				continue
			}
			if !hasPrimaryKeyAddition(&next, table.TableName, semantics) {
				next.ConstraintsAdded = append(next.ConstraintsAdded, difftypes.ConstraintAdditionInfo{Name: "PRIMARY", TableName: table.TableName, Type: "PRIMARY KEY", Columns: []string{column.ColumnName}})
			}
			column.Changes = maps.Clone(column.Changes)
			delete(column.Changes, "primary_key")
			table.ColumnsModified[j] = column
		}
		next.TablesModified[i] = table
	}
	retainCounterIndexUntilPrimary(&next, semantics)
	return &next
}

// retainCounterIndexUntilPrimary keeps the index that currently supports a
// counter until the new primary key can support it. Its replacement no
// longer reads the counter, so both halves go after primary-key creation.
func retainCounterIndexUntilPrimary(diff *difftypes.SchemaDiff, semantics identifier.Semantics) {
	if len(diff.IndexesAdded) == 0 || len(diff.ConstraintsAdded) == 0 {
		return
	}
	removed := indexscope.NewConflictSetWithSemantics(semantics, diff.IndexRemovals())
	keys := autoIncrementKeys{semantics: semantics}
	diff.IndexesAdded = slices.Clone(diff.IndexesAdded)
	observed := make(map[string]schemacapture.TableObservation)
	for _, table := range diff.ObservedConstraintHosts {
		observed[keys.tableKey(table.Table.QualifiedName())] = table
	}
	for _, table := range diff.TablesModified {
		observed[keys.tableKey(table.TableName)] = table.Current
	}
	for _, add := range diff.ConstraintsAdded {
		if add.Type != "PRIMARY KEY" || len(add.Columns) == 0 {
			continue
		}
		table := difftypes.TableDiff{TableName: add.TableName, Current: observed[keys.tableKey(add.TableName)]}
		if !keys.holdsCounter(&table, add.Columns[0]) {
			continue
		}
		for i := range diff.IndexesAdded {
			change := &diff.IndexesAdded[i]
			ref := difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}
			if keys.tableKey(change.TableName) != keys.tableKey(add.TableName) || keys.sameColumn(firstColumnOfIndex(change.Index), add.Columns[0]) ||
				len(change.Replaces) != 0 || !removed.Contains(ref) {
				continue
			}
			for _, index := range table.Current.Indexes {
				if keys.sameKeyName(index.Name, change.Index.Name) && keys.startsWith(index.Columns, add.Columns[0]) {
					change.Replaces = slices.Collect(removed.Matches(ref))
					break
				}
			}
		}
	}
}

func hasPrimaryKeyAddition(diff *difftypes.SchemaDiff, table string, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return add.Type == "PRIMARY KEY" && semantics.QualifiedTableIdentityKey(add.TableName) == semantics.QualifiedTableIdentityKey(table)
	})
}
