package mysql

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/planner/constraintplan"
	"ptah.run/internal/planner/keyrelease"
)

// keyColumnDrops is the dropped columns that the removed primary key of their table
// lists, on the MySQL family. Each leaves in the statement that drops the key.
//
// The column drop does not go ahead of the key's drop. Measured on MariaDB 11.8 and
// 12.3, `DROP COLUMN created` answers Error 1072 while the key lists created beside
// another column; MySQL 8.4 and 26.10 take it and narrow the key. Where the column is
// the key's only column, both servers drop the key with it, and the `DROP PRIMARY KEY`
// that follows answers Error 1091.
//
// The key's drop does not go ahead as a statement of its own either. Measured on MySQL
// 8.4 and MariaDB 11.8, `DROP PRIMARY KEY, DROP COLUMN created` answers Error 1075 while
// id is AUTO_INCREMENT, and MariaDB answers errno 150 while a foreign key references
// id, though `ADD PRIMARY KEY (id)` would give both a key in the next statement. So
// where the plan adds the table's key back, the column goes in the statement that
// replaces the key, `DROP PRIMARY KEY, DROP COLUMN created, ADD PRIMARY KEY (id)`,
// which both servers take; see [Planner.addPrimaryKeyConstraintsWithTables]. Where it
// does not, the key goes in the statement that drops the first such column,
// `DROP PRIMARY KEY, DROP COLUMN created`.
type keyColumnDrops struct {
	semantics identifier.Semantics
	// byTable is, for each table with such a column, its key and those columns.
	byTable map[string]keyColumnDrop
}

// keyColumnDrop is one table's removed primary key and the dropped columns it lists.
type keyColumnDrop struct {
	key difftypes.ConstraintRemovalInfo
	// columns are the dropped columns the key lists, in the order the table drops them.
	columns []string
	// replaced says the plan adds the table's key back, in a statement the columns join.
	replaced bool
	// operations are the drops the statement holds for columns: each column, after the
	// indexes it has to share a statement with ([autoIncrementKeys.droppedWith]).
	operations []ast.AlterOperation
	support    []ast.AlterOperation
}

// keyColumnDropsOf answers diff's columns of this kind on the MySQL family, and none on
// the other dialects of this planner. A key released holds is dropped ahead of the column
// changes, and one [keyrelease.PrimaryKeysBehindAutoIncrement] finds with the column change
// that gives up AUTO_INCREMENT, so the column drops after it as it is. A table whose key
// addition another statement writes, a CREATE TABLE, a rename or the MODIFY COLUMN of
// its column, is left out too: no replacement statement is there to hold the column.
func (p *Planner) keyColumnDropsOf(diff *difftypes.SchemaDiff, released keyrelease.Releases, keys autoIncrementKeys, taken *takeoverLedger) keyColumnDrops {
	drops := keyColumnDrops{
		semantics: diff.EffectiveIdentifierSemantics(p.targetDialect()),
		byTable:   make(map[string]keyColumnDrop),
	}
	if !p.isMySQLFamily() {
		return drops
	}
	elsewhere := released.With(keyrelease.PrimaryKeysBehindAutoIncrement(diff, p.targetDialect())).ConstraintSet()
	for _, table := range diff.TablesModified {
		if len(table.ColumnsRemoved) == 0 {
			continue
		}
		for _, key := range diff.ConstraintsRemoved {
			if elsewhere.Has(key.Identity, key.Type) || !strings.EqualFold(key.Type, "PRIMARY KEY") ||
				drops.tableKey(key.TableName) != drops.tableKey(table.TableName) {
				continue
			}
			drop := keyColumnDrop{key: key}
			for _, field := range table.ColumnsRemoved {
				if slices.ContainsFunc(key.Columns, func(name string) bool { return drops.sameColumn(name, field.Name) }) {
					drop.columns = append(drop.columns, field.Name)
					drop.operations = append(drop.operations, keys.droppedWith(table.TableName, field.Name, taken)...)
					drop.operations = append(drop.operations, &ast.DropColumnOperation{ColumnName: field.Name})
				}
			}
			if len(drop.columns) == 0 {
				continue
			}
			addition, added := drops.additionOf(diff, key)
			if added && !p.replacesKeyInOneStatement(diff, addition) {
				continue
			}
			drop.replaced = added
			if !added {
				drop.support = p.counterKeyBeforeColumnDrop(diff, table, key, keys, taken)
			}
			drops.byTable[drops.tableKey(table.TableName)] = drop
		}
	}
	return drops
}

// counterKeyBeforeColumnDrop puts the replacement support for a surviving
// counter in the statement that drops its old primary key and a key column.
func (p *Planner) counterKeyBeforeColumnDrop(diff *difftypes.SchemaDiff, table difftypes.TableDiff, key difftypes.ConstraintRemovalInfo, keys autoIncrementKeys, taken *takeoverLedger) []ast.AlterOperation {
	for _, column := range table.Current.Table.Columns {
		if !column.IsAutoIncrement || !keys.startsWith(key.Columns, column.Name) || keys.keepsAKey(diff, &table, column.Name) ||
			slices.ContainsFunc(table.ColumnsRemoved, func(field schemamodel.Field) bool { return keys.sameColumn(field.Name, column.Name) }) {
			continue
		}
		p.gainAutoIncrementKey(keys, diff, table.TableName, column.Name)
		support, _ := keys.gainedBy(table.TableName, column.Name, taken)
		return support
	}
	return nil
}

// primaryKeysUnderColumnDrops answers the removed primary keys that go ahead of the
// column changes because their table drops a column they list; see
// [keyrelease.PrimaryKeysUnderColumnDrops]. The MySQL family drops the column in the
// statement that drops the key instead, since a key dropped on its own leaves an
// AUTO_INCREMENT column without one ([keyColumnDrops]), so it gets none here.
func (p *Planner) primaryKeysUnderColumnDrops(diff *difftypes.SchemaDiff) keyrelease.Releases {
	if p.isMySQLFamily() {
		return keyrelease.Releases{}
	}
	return keyrelease.PrimaryKeysUnderColumnDrops(diff, p.targetDialect())
}

// replacesKeyInOneStatement reports whether [Planner.addPrimaryKeyConstraintsWithTables]
// writes the key addition add in a statement of its own, the one that replaces the key.
// It skips the additions this leaves out, so a column held for one of them would never
// be dropped.
func (p *Planner) replacesKeyInOneStatement(diff *difftypes.SchemaDiff, add difftypes.ConstraintAdditionInfo) bool {
	semantics := diff.EffectiveIdentifierSemantics(p.targetDialect())
	return add.Type == "PRIMARY KEY" && add.TableName != "" && len(add.Columns) > 0 && add.RenamedFrom == "" &&
		!objectlookup.Contains(diff.TablesAdded.Names(), add.TableName, semantics) &&
		!keyWrittenWithItsColumn(diff, add, semantics)
}

// additionOf answers the addition of the primary key key removes, which a replacement
// pairs with the removal by identity.
func (d keyColumnDrops) additionOf(diff *difftypes.SchemaDiff, key difftypes.ConstraintRemovalInfo) (difftypes.ConstraintAdditionInfo, bool) {
	for _, add := range diff.ConstraintsAdded {
		if strings.EqualFold(add.Type, "PRIMARY KEY") && add.Identity == key.Identity {
			return add, true
		}
	}
	return difftypes.ConstraintAdditionInfo{}, false
}

func (d keyColumnDrops) tableKey(table string) string {
	return d.semantics.QualifiedTableIdentityKey(table)
}

func (d keyColumnDrops) sameColumn(a, b string) bool {
	return d.semantics.ColumnIdentityKey(a) == d.semantics.ColumnIdentityKey(b)
}

// held reports a column the statement replacing its table's key drops, which the column
// drops of [Planner.modifyExistingTables] leave out.
func (d keyColumnDrops) held(table, column string) bool {
	drop, ok := d.byTable[d.tableKey(table)]
	return ok && drop.replaced && slices.ContainsFunc(drop.columns, func(name string) bool { return d.sameColumn(name, column) })
}

// droppedWith is the key drop the statement dropping column holds: the drop of the key
// the plan does not add back, in the statement of the first column it lists.
func (d keyColumnDrops) droppedWith(table, column string, caps capability.Capabilities) []ast.AlterOperation {
	drop, ok := d.byTable[d.tableKey(table)]
	if !ok || drop.replaced || !d.sameColumn(drop.columns[0], column) {
		return nil
	}
	return append([]ast.AlterOperation{dropPrimaryKeyOperation(drop.key, caps)}, drop.support...)
}

// keysDroppedWithColumns keys the primary keys the column drops hold, which the
// constraint removals leave out.
func (d keyColumnDrops) keysDroppedWithColumns() constraintplan.Drops {
	dropped := make(constraintplan.Drops)
	for _, drop := range d.byTable {
		if !drop.replaced {
			dropped.Claim(drop.key.Identity, drop.key.Type)
		}
	}
	return dropped
}

// withKeyReplacement puts into alter, the statement that replaces the key of table,
// the drops of the columns that key lists, ahead of the addition alter ends with, and
// the warnings that go after it. alter is then one statement.
func (d keyColumnDrops) withKeyReplacement(table string, alter *ast.AlterTableNode) []ast.Node {
	drop, ok := d.byTable[d.tableKey(table)]
	if !ok || !drop.replaced || len(alter.Operations) == 0 {
		return nil
	}
	addition := alter.Operations[len(alter.Operations)-1]
	operations := slices.Concat(alter.Operations[:len(alter.Operations)-1], drop.operations, []ast.AlterOperation{addition})
	alter.Operations, alter.OneStatement = operations, slices.Clone(operations)
	warnings := make([]ast.Node, 0, len(drop.columns))
	for _, column := range drop.columns {
		warnings = append(warnings, droppedColumnWarning(table, column))
	}
	return warnings
}

// droppedColumnWarning is the comment that follows the statement dropping column.
func droppedColumnWarning(table, column string) ast.Node {
	return ast.NewDescriptiveComment(fmt.Sprintf("WARNING: Dropping column %s.%s - This will delete data!", table, column))
}

// dropPrimaryKeyOperation is the clause that drops the primary key info removes.
func dropPrimaryKeyOperation(info difftypes.ConstraintRemovalInfo, caps capability.Capabilities) *ast.DropConstraintOperation {
	return &ast.DropConstraintOperation{
		ConstraintName: info.Name, PrimaryKey: true,
		IfExists: caps.Has(capability.DropConstraintIfExists),
	}
}
