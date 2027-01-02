package mysql

import (
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/descriptortable"
	"ptah.run/internal/modelast"
	"ptah.run/internal/objectlookup"
	"ptah.run/internal/planner/columnchange"
)

// generatedKeysAreColumnFlags holds each descriptor's
// Comparison.GeneratedKeyIsColumnFlag.
var generatedKeysAreColumnFlags = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Comparison.GeneratedKeyIsColumnFlag
})

// primaryKeysDroppedFirst holds each descriptor's
// Grammar.Constraints.PrimaryKeyDroppedFirst.
var primaryKeysDroppedFirst = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Grammar.Constraints.PrimaryKeyDroppedFirst
})

// keysOwnNotNull holds each descriptor's Comparison.KeyOwnsNotNull.
var keysOwnNotNull = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Comparison.KeyOwnsNotNull
})

// losesPrimaryKey reports whether the change takes the primary key away from
// its column.
func losesPrimaryKey(column difftypes.ColumnDiff) bool {
	return column.Changes["primary_key"] == "true -> false"
}

// losesUnnamedPrimaryKey reports whether a column of the table gives up the
// primary key, or the table drops a column of the key, while the diff removes no
// primary key of the table by name.
//
// That is the key the server named for a column, which a target that sets
// Comparison.GeneratedKeyIsColumnFlag reads onto the column's flag and not as a
// constraint. MODIFY leaves such a key as it was: measured on Oracle Free 23.26,
// `MODIFY (id NUMBER(10))` keeps the key, and a plan that wrote only that never
// converged. `DROP COLUMN created` is refused with ORA-12991 while the key lists
// created beside another column. `DROP PRIMARY KEY` finds the key with no name,
// so the plan drops it ahead of the column changes and of a key it adds over
// other columns.
func (p *Planner) losesUnnamedPrimaryKey(diff *difftypes.SchemaDiff, tableDiff *difftypes.TableDiff, semantics identifier.Semantics) bool {
	if !generatedKeysAreColumnFlags.Get(p.targetDialect()) ||
		(!slices.ContainsFunc(tableDiff.ColumnsModified, losesPrimaryKey) && !dropsKeyColumn(tableDiff, semantics)) {
		return false
	}
	return !slices.ContainsFunc(diff.ConstraintsRemoved, func(info difftypes.ConstraintRemovalInfo) bool {
		return strings.EqualFold(info.Type, "PRIMARY KEY") && objectlookup.Same(tableDiff.TableName, info.TableName, semantics)
	})
}

// dropsKeyColumn reports whether the table drops a column the read found in its
// primary key. The removal carries no key ([difftypes.TableDiff.ColumnsRemoved]),
// so the table as the comparison found it answers.
func dropsKeyColumn(tableDiff *difftypes.TableDiff, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(tableDiff.Current.Table.Columns, func(column catalog.Column) bool {
		return column.IsPrimaryKey && slices.ContainsFunc(tableDiff.ColumnsRemoved, func(removed schemamodel.Field) bool {
			return semantics.ColumnIdentityKey(removed.Name) == semantics.ColumnIdentityKey(column.Name)
		})
	})
}

// keyOwnedNotNull reports whether the column loses a primary key that is the
// only reason it is NOT NULL ([difftypes.ColumnDiff.CurrentNotNullFromKey]),
// on a target whose key owns the NOT NULL it gives
// ([descriptor.Comparison.KeyOwnsNotNull]). The key's removal then decides the
// column's nullability by itself. On any other target a dropped key leaves
// the column as it was, and the mark says nothing.
func (p *Planner) keyOwnedNotNull(column difftypes.ColumnDiff) bool {
	return keysOwnNotNull.Get(p.targetDialect()) && column.CurrentNotNullFromKey && losesPrimaryKey(column)
}

// leavesNotNullToAddedKey reports whether a column that gains a primary key the
// plan adds with a statement of its own leaves its change from nullable to NOT
// NULL to that key, on a target whose key owns the NOT NULL it gives
// ([descriptor.Comparison.KeyOwnsNotNull]). The key makes the column NOT NULL,
// so the column needs no NOT NULL of its own:
// measured on Oracle Free 23.26.3, `MODIFY (id NOT NULL)` ahead of `ADD
// PRIMARY KEY (id)` leaves a server-named check beside the key, and the ADD
// alone holds the key and leaves ID not nullable.
//
// The schema model does not tell a column declared `NOT NULL PRIMARY KEY` from
// one declared `PRIMARY KEY`, so both are planned the same way, as the Oracle
// renderer writes both in a CREATE TABLE. A rollback that gives back the NOT
// NULL a column held of its own says so ([difftypes.ColumnDiff.DesiredOwnNotNull]).
func (p *Planner) leavesNotNullToAddedKey(column difftypes.ColumnDiff) bool {
	return keysOwnNotNull.Get(p.targetDialect()) && column.Changes["nullable"] == "true -> false" && !column.DesiredOwnNotNull
}

// leavesNotNullToAddedTableKey reports whether a column that a table-level
// primary key the plan adds makes NOT NULL, and that the declaration leaves
// nullable ([difftypes.ColumnDiff.DesiredNotNullFromKey]), leaves its change
// from nullable to NOT NULL to that key, on a target whose key owns the NOT
// NULL it gives ([descriptor.Comparison.KeyOwnsNotNull]).
//
// Measured on Oracle Free 23.26.4 over `CREATE TABLE t (a NUMBER(10), b
// NUMBER(10))`: `ADD CONSTRAINT t_pk PRIMARY KEY (a, b)` alone leaves T_PK as
// the table's only constraint and both columns not nullable, and `MODIFY (a
// NOT NULL)` ahead of it leaves a server-named "A" IS NOT NULL check beside
// the key. A column the declaration writes NOT NULL keeps its own check, as it
// does in a CREATE TABLE.
func (p *Planner) leavesNotNullToAddedTableKey(
	diff *difftypes.SchemaDiff,
	tableName string,
	column difftypes.ColumnDiff,
	semantics identifier.Semantics,
) bool {
	return keysOwnNotNull.Get(p.targetDialect()) && column.DesiredNotNullFromKey &&
		column.Changes["nullable"] == "true -> false" &&
		slices.ContainsFunc(diff.ConstraintsAdded, func(info difftypes.ConstraintAdditionInfo) bool {
			return strings.EqualFold(info.Type, "PRIMARY KEY") && objectlookup.Same(tableName, info.TableName, semantics) &&
				slices.ContainsFunc(info.Columns, func(name string) bool {
					return semantics.ColumnIdentityKey(name) == semantics.ColumnIdentityKey(column.ColumnName)
				})
		})
}

// removesPrimaryKeyOf reports whether the diff removes the primary key of the
// table by name.
func removesPrimaryKeyOf(diff *difftypes.SchemaDiff, tableName string, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(diff.ConstraintsRemoved, func(info difftypes.ConstraintRemovalInfo) bool {
		return strings.EqualFold(info.Type, "PRIMARY KEY") && objectlookup.Same(tableName, info.TableName, semantics)
	})
}

// statesNotNullBeforeKeyLoss answers the statement that gives each column the
// plan takes a key from, and that is NOT NULL only through the key, a NOT NULL
// of its own where the declaration wants one.
//
// Measured on Oracle Free 23.26, DROP PRIMARY KEY makes such a column nullable,
// and MODIFY (id NOT NULL) then succeeds. Before the drop it succeeds as well,
// since a key column accepts the clause and adds the column's own constraint,
// which the drop leaves in place. After it, the same clause on a column that
// already holds the constraint answers ORA-01442, so only the read can say
// which of the two a column is, and the statement goes ahead of the drop in
// either case. One plan then converges for a column declared `NOT NULL` and
// for one declared `PRIMARY KEY`.
func (p *Planner) statesNotNullBeforeKeyLoss(tableDiff *difftypes.TableDiff, diff *difftypes.SchemaDiff) []ast.Node {
	var statements []ast.Node
	for _, column := range tableDiff.ColumnsModified {
		if !p.keyOwnedNotNull(column) || column.Desired.Nullable || column.Desired.Name == "" {
			continue
		}
		field := column.Desired
		field.Primary, field.Unique = false, false
		modify := &ast.ModifyColumnOperation{
			Column:              modelast.FromField(field, diff.DeclaredUserTypes.Enums, p.targetDialect()),
			PreviousNullable:    true,
			HasPreviousNullable: true,
			Changed:             columnchange.Properties(difftypes.ColumnDiff{Changes: map[string]string{"nullable": "true -> false"}}),
			HasChanged:          true,
		}
		statements = append(statements, &ast.AlterTableNode{Name: tableDiff.TableName, Operations: []ast.AlterOperation{modify}})
	}
	return statements
}

// dropUnnamedPrimaryKey appends what a table that loses a key Oracle named
// needs ahead of its column changes: the NOT NULL a column held only through
// the key, then the key's drop. It reports whether the drop was written.
func (p *Planner) dropUnnamedPrimaryKey(
	result []ast.Node,
	diff *difftypes.SchemaDiff,
	tableDiff *difftypes.TableDiff,
	semantics identifier.Semantics,
) ([]ast.Node, bool) {
	result = append(result, p.statesNotNullBeforeKeyLoss(tableDiff, diff)...)
	if !p.losesUnnamedPrimaryKey(diff, tableDiff, semantics) {
		return result, false
	}
	return append(result, &ast.AlterTableNode{Name: tableDiff.TableName, Operations: []ast.AlterOperation{
		&ast.DropConstraintOperation{PrimaryKey: true},
	}}), true
}

// columnsWithoutKeyOwnedChanges returns the modified columns without what the
// removal of their key already does: the primary_key entry where the plan drops
// the key with a statement of its own, and the nullable entry of a column that
// is NOT NULL through the key alone and is declared nullable, which the removal
// makes so. MODIFY (id NULL) on it answers ORA-01451 once the key is gone, and
// measured on Oracle Free 23.26.4 it answers the same while the key stands. A
// column with nothing else to change is left out, and one with only a comment
// change stays for the comment.
//
// tableKeyRemoved says the plan removes the table's primary key by name. A
// column of a table-level key reads no primary_key change in a rollback, which
// reverses a comparison that laid the key's NOT NULL over the column
// ([difftypes.ColumnDiff.DesiredNotNullFromKey]), so the removal is read from
// the table.
func (p *Planner) columnsWithoutKeyOwnedChanges(columns []difftypes.ColumnDiff, keyDropped, tableKeyRemoved bool) []difftypes.ColumnDiff {
	kept := make([]difftypes.ColumnDiff, 0, len(columns))
	for _, column := range columns {
		dropKey := keyDropped && losesPrimaryKey(column)
		keyOwned := p.keyOwnedNotNull(column) ||
			keysOwnNotNull.Get(p.targetDialect()) && column.CurrentNotNullFromKey && tableKeyRemoved
		dropNullable := keyOwned && column.Changes["nullable"] == "false -> true"
		if !dropKey && !dropNullable {
			kept = append(kept, column)
			continue
		}
		column.Changes = maps.Clone(column.Changes)
		if dropKey {
			delete(column.Changes, "primary_key")
		}
		if dropNullable {
			delete(column.Changes, "nullable")
		}
		if len(column.Changes) > 0 || column.CommentChange != nil {
			kept = append(kept, column)
		}
	}
	return kept
}

// foreignKeysHoldTheirKeys holds each descriptor's
// Comparison.ForeignKeyHoldsItsKey.
var foreignKeysHoldTheirKeys = descriptortable.New(func(described descriptor.Dialect) bool {
	return described.Comparison.ForeignKeyHoldsItsKey
})

// keyRemovalsBeforeForeignKeys answers the removals of a primary key or a
// unique constraint that go ahead of the additions, on a target where a
// foreign key holds the key it references
// (descriptor.Comparison.ForeignKeyHoldsItsKey) and a table may hold two keys
// over one column list: a key over the columns of a table a foreign key the
// plan adds references. The server binds the foreign key to one of the keys
// over those columns when it adds it; added while the key the plan removes
// still stands, it may take that one, and the removal after the additions
// fails. Measured on SQL Server 2025: beside u_a PRIMARY KEY (id) and u_id_uq
// UNIQUE (id), ADD FOREIGN KEY (uid) REFERENCES u (id) binds to u_id_uq, and
// DROP CONSTRAINT u_id_uq then fails with error 3725. The rollback of a key
// moved off id, with a UNIQUE added over id for a foreign key the declaration
// keeps, has that shape. A key the plan renames in place is not among them.
func (p *Planner) keyRemovalsBeforeForeignKeys(diff *difftypes.SchemaDiff, semantics identifier.Semantics) []difftypes.ConstraintRemovalInfo {
	if !foreignKeysHoldTheirKeys.Get(p.targetDialect()) || holdsOneKeyPerColumnList(p.targetDialect()) {
		return nil
	}
	var removals []difftypes.ConstraintRemovalInfo
	for _, info := range diff.ConstraintsRemoved {
		if !isKeyType(info.Type) || info.TableName == "" || len(info.Columns) == 0 {
			continue
		}
		renamed := slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
			return add.RenamedFrom != "" && constraintscope.Identity(semantics, add.TableName, add.RenamedFrom) == info.Identity
		})
		referenced := slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
			return strings.EqualFold(add.Type, "FOREIGN KEY") && objectlookup.Same(add.ForeignTable, info.TableName, semantics) &&
				constraintscope.ReferencesColumns(info.Columns, add.ForeignColumns, semantics)
		})
		if referenced && !renamed {
			removals = append(removals, info)
		}
	}
	return removals
}

// appendNewRemovals appends to removals each of more that removals does not
// hold yet, by identity: a primary key both [Planner.primaryKeyRemovalsBeforeAdditions]
// and [Planner.keyRemovalsBeforeForeignKeys] answer is dropped once.
func appendNewRemovals(removals, more []difftypes.ConstraintRemovalInfo) []difftypes.ConstraintRemovalInfo {
	for _, info := range more {
		if !slices.ContainsFunc(removals, func(held difftypes.ConstraintRemovalInfo) bool { return held.Identity == info.Identity }) {
			removals = append(removals, info)
		}
	}
	return removals
}

// removalsFreeingKeyNames answers the removals of the constraints whose name a
// primary key the plan renames in place takes, where a constraint's name is taken
// in its whole schema. The removal step runs after the additions, and the rename
// fails while another constraint holds the name: measured on Oracle Free 23.26,
// RENAME CONSTRAINT answers ORA-02264. A name another renamed key gives up is the
// business of [constraintscope.OrderPrimaryKeyRenames], and a constraint that leaves
// with its table that of [keyrename.Place].
func (p *Planner) removalsFreeingKeyNames(diff *difftypes.SchemaDiff, semantics identifier.Semantics) []difftypes.ConstraintRemovalInfo {
	if !renamesKeysInOneNamespace.Get(p.targetDialect()) {
		return nil
	}
	taken := make(map[difftypes.ConstraintIdentity]bool)
	for _, add := range diff.ConstraintsAdded {
		if constraintscope.PrimaryKeyRename(add) {
			taken[constraintscope.InSchema(constraintscope.Identity(semantics, add.TableName, add.Name))] = true
		}
	}
	var removals []difftypes.ConstraintRemovalInfo
	for _, info := range diff.ConstraintsRemoved {
		if info.TableName != "" && !strings.EqualFold(info.Type, "PRIMARY KEY") &&
			!objectlookup.Contains(diff.TablesRemoved.Names(), info.TableName, semantics) &&
			taken[constraintscope.InSchema(constraintscope.Identity(semantics, info.TableName, info.Name))] {
			removals = append(removals, info)
		}
	}
	return removals
}

// primaryKeyRemovalsBeforeAdditions answers the removals of a table's primary
// key that go ahead of the additions, for a target that sets
// Grammar.Constraints.PrimaryKeyDroppedFirst: a table that gains a primary key
// in the plan and loses its old one under another name. Measured on Oracle Free
// 23.26, the ADD answers ORA-02260 while the old key stands, and SQL Server
// 2025 answers error 1779; the removal step runs after the additions. A key
// the plan renames in place is not among them
// ([difftypes.ConstraintAdditionInfo.RenamedFrom]): dropped here, the key is
// gone before the rename runs.
func (p *Planner) primaryKeyRemovalsBeforeAdditions(diff *difftypes.SchemaDiff, semantics identifier.Semantics) []difftypes.ConstraintRemovalInfo {
	if !primaryKeysDroppedFirst.Get(p.targetDialect()) {
		return nil
	}
	var removals []difftypes.ConstraintRemovalInfo
	for _, info := range diff.ConstraintsRemoved {
		if !strings.EqualFold(info.Type, "PRIMARY KEY") || info.TableName == "" {
			continue
		}
		renamed := slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
			return add.RenamedFrom != "" && constraintscope.Identity(semantics, add.TableName, add.RenamedFrom) == info.Identity
		})
		replaced := slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
			return strings.EqualFold(add.Type, "PRIMARY KEY") && objectlookup.Same(add.TableName, info.TableName, semantics) &&
				!objectlookup.Contains(diff.TablesAdded.Names(), add.TableName, semantics)
		})
		if replaced && !renamed {
			removals = append(removals, info)
		}
	}
	return removals
}
