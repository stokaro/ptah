package mysql

import (
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/modelast"
	"ptah.run/internal/planner/keyrelease"
)

// autoIncrementKeys is the plain indexes and the UNIQUE constraints that have to share a
// statement with the AUTO_INCREMENT column they are the key of. MySQL and MariaDB answer 1075
// to a statement that leaves such a column without a key, and a key counts only where the
// column comes first in it. Everywhere else a plan writes a key as a statement of its own: the
// table or the column first and the key after it, or the key gone and the column after it.
// Dropped first, the column takes a one-column key with it, so the drop then answers 1091, and
// MariaDB answers 1072 to the drop of a column a key over several columns lists. Only one
// statement does both.
type autoIncrementKeys struct {
	semantics identifier.Semantics
	// gained is, for each column that becomes AUTO_INCREMENT, the one addition that gives it
	// its key. lost is, for each column that goes or stops being AUTO_INCREMENT, the names of
	// the removed keys its statement drops.
	gained map[string]gainedKey
	lost   map[string][]string
	// behind is, for each column that stops being AUTO_INCREMENT, the removed UNIQUE
	// constraints over it. Each keeps its place after the column change, where another key a
	// foreign key needs is already in, unless the plan drops it ahead of the column changes;
	// see [autoIncrementKeys.holdBack].
	behind map[string][]difftypes.ConstraintRemovalInfo
	// written is every index above, and added and dropped are the UNIQUE constraints, for the
	// steps that would otherwise write them.
	written        map[difftypes.IndexRef]struct{}
	added, dropped map[constraintHostKey]struct{}
}

// gainedKey is one key an AUTO_INCREMENT column takes: a plain index or a UNIQUE constraint.
type gainedKey struct {
	index      *ast.IndexNode
	constraint *ast.ConstraintNode
	// replaces is what the statement drops for the addition: what it takes over from, see
	// [difftypes.IndexChange.Replaces], and the removed key whose name it takes, which is free
	// only once that key is gone.
	replaces []difftypes.IndexRef
}

// operations are the clauses that go into the column's statement for the key.
func (g gainedKey) operations(taken *takeoverLedger) []ast.AlterOperation {
	operations := taken.drops(g.replaces)
	if g.constraint != nil {
		return append(operations, &ast.AddConstraintOperation{Constraint: g.constraint})
	}
	return append(operations, &ast.AddIndexOperation{Index: g.index})
}

// autoIncrementKeysOf answers diff's keys of this kind on the MySQL family, and none on the
// other dialects of this planner.
func (p *Planner) autoIncrementKeysOf(diff *difftypes.SchemaDiff) autoIncrementKeys {
	keys := autoIncrementKeys{
		semantics: diff.EffectiveIdentifierSemantics(p.targetDialect()),
		gained:    make(map[string]gainedKey),
		lost:      make(map[string][]string),
		behind:    make(map[string][]difftypes.ConstraintRemovalInfo),
		written:   make(map[difftypes.IndexRef]struct{}),
		added:     make(map[constraintHostKey]struct{}),
		dropped:   make(map[constraintHostKey]struct{}),
	}
	if !p.isMySQLFamily() {
		return keys
	}
	for _, creation := range diff.TablesAdded {
		for _, field := range creation.Fields {
			if field.AutoInc && !field.Primary && !field.Unique && !keys.primaryKeyStartsWith(creation.Constraints, field.Name) {
				p.gainAutoIncrementKey(keys, diff, creation.Table.QualifiedName(), field.Name)
			}
		}
	}
	for i := range diff.TablesModified {
		table := &diff.TablesModified[i]
		for _, field := range table.ColumnsAdded {
			if field.AutoInc && !field.Primary && !field.Unique {
				p.gainAutoIncrementKey(keys, diff, table.TableName, field.Name)
			}
		}
		for _, column := range table.ColumnsModified {
			p.changeAutoIncrementKeys(keys, diff, table, column)
		}
		for _, field := range table.ColumnsRemoved {
			if field.AutoInc {
				keys.loseIndexes(diff, table, field.Name)
				keys.loseUniques(diff, table.TableName, field.Name, keyrelease.DroppedWithColumns(diff, p.targetDialect()))
			}
		}
	}
	return keys
}

// changeAutoIncrementKeys records the keys that go with column of table becoming AUTO_INCREMENT
// or giving it up.
func (p *Planner) changeAutoIncrementKeys(keys autoIncrementKeys, diff *difftypes.SchemaDiff, table *difftypes.TableDiff, column difftypes.ColumnDiff) {
	switch column.Changes["auto_increment"] {
	case "false -> true":
		if len(primaryKeyWrittenWithItsColumn(diff, table.TableName, column.ColumnName, keys.semantics).Columns) == 0 {
			p.gainAutoIncrementKey(keys, diff, table.TableName, column.ColumnName)
		}
	case "true -> false":
		keys.behind[keys.key(table.TableName, column.ColumnName)] = keys.uniquesOver(diff, table.TableName, column.ColumnName)
		if !keyrelease.GivesUpAutoIncrementKey(column) {
			keys.loseIndexes(diff, table, column.ColumnName)
		}
	}
}

func (k autoIncrementKeys) key(table, column string) string {
	return k.tableKey(table) + "\x00" + k.semantics.ColumnIdentityKey(column)
}

func (k autoIncrementKeys) tableKey(table string) string {
	return k.semantics.QualifiedTableIdentityKey(table)
}

// gainAutoIncrementKey records the first addition of diff that starts with column of table as
// the key the column's statement writes: an index, or else a UNIQUE constraint. One is enough,
// and the others keep a statement of their own.
func (p *Planner) gainAutoIncrementKey(keys autoIncrementKeys, diff *difftypes.SchemaDiff, table, column string) {
	for _, change := range diff.IndexesAdded {
		if keys.tableKey(change.TableName) == keys.tableKey(table) && keys.sameColumn(firstColumnOfIndex(change.Index), column) {
			keys.gained[keys.key(table, column)] = gainedKey{
				index: indexOfChange(change), replaces: slices.Concat(change.Replaces, keys.renew(diff, table, change.Index.Name)),
			}
			keys.written[difftypes.IndexRef{Name: change.Index.Name, TableName: change.TableName}] = struct{}{}
			return
		}
	}
	for _, add := range diff.ConstraintsAdded {
		if keys.tableKey(add.TableName) == keys.tableKey(table) && keys.uniqueOver(add.Type, add.Columns, column) {
			keys.gained[keys.key(table, column)] = gainedKey{
				constraint: p.constraintAdditionNode(add), replaces: slices.Concat(add.Replaces, keys.renew(diff, table, add.Name)),
			}
			keys.added[constraintscope.Identity(keys.semantics, add.TableName, add.Name)] = struct{}{}
			return
		}
	}
}

// renew answers the keys called name that diff removes from table, and marks each removal as
// written.
func (k autoIncrementKeys) renew(diff *difftypes.SchemaDiff, table, name string) []difftypes.IndexRef {
	var renewed []difftypes.IndexRef
	for _, ref := range diff.IndexRemovals() {
		if k.tableKey(ref.TableName) == k.tableKey(table) && k.sameKeyName(ref.Name, name) {
			k.written[ref] = struct{}{}
			renewed = append(renewed, ref)
		}
	}
	for _, info := range diff.ConstraintsRemoved {
		if strings.EqualFold(info.Type, "UNIQUE") && k.tableKey(info.TableName) == k.tableKey(table) && k.sameKeyName(info.Name, name) {
			k.dropped[constraintscope.Identity(k.semantics, info.TableName, info.Name)] = struct{}{}
			renewed = append(renewed, difftypes.IndexRef{Name: info.Name, TableName: info.TableName})
		}
	}
	return renewed
}

func (k autoIncrementKeys) loseIndexes(diff *difftypes.SchemaDiff, table *difftypes.TableDiff, column string) {
	for _, ref := range diff.IndexRemovals() {
		if k.tableKey(ref.TableName) != k.tableKey(table.TableName) {
			continue
		}
		for i := range table.Current.Indexes {
			index := &table.Current.Indexes[i]
			first := index.Columns
			if index.Name == ref.Name && len(first) > 0 && k.sameColumn(first[0], column) {
				k.lost[k.key(table.TableName, column)] = append(k.lost[k.key(table.TableName, column)], ref.Name)
				k.written[ref] = struct{}{}
			}
		}
	}
}

// loseUniques records the removed UNIQUE constraints that start with column of table as
// dropped in the column's statement, but those withColumn holds, which the server drops with
// the column and no statement names.
func (k autoIncrementKeys) loseUniques(diff *difftypes.SchemaDiff, table, column string, withColumn map[difftypes.ConstraintIdentity]struct{}) {
	for _, info := range k.uniquesOver(diff, table, column) {
		if _, gone := withColumn[info.Identity]; gone {
			continue
		}
		k.lost[k.key(table, column)] = append(k.lost[k.key(table, column)], info.Name)
		k.dropped[info.Identity] = struct{}{}
	}
}

// uniquesOver answers the removed UNIQUE constraints of diff that start with column of table.
func (k autoIncrementKeys) uniquesOver(diff *difftypes.SchemaDiff, table, column string) []difftypes.ConstraintRemovalInfo {
	var over []difftypes.ConstraintRemovalInfo
	for _, info := range diff.ConstraintsRemoved {
		if k.tableKey(info.TableName) == k.tableKey(table) && k.uniqueOver(info.Type, info.Columns, column) {
			info.Identity = constraintscope.Identity(k.semantics, info.TableName, info.Name)
			over = append(over, info)
		}
	}
	return over
}

// holdBack answers released without the keys the column statements hold, which released would
// drop ahead of the column they are the key of. A UNIQUE constraint over a column that stops
// being AUTO_INCREMENT joins the column's statement here, and only here.
func (k autoIncrementKeys) holdBack(released keyrelease.Releases) keyrelease.Releases {
	ahead := released.ConstraintSet()
	for column, uniques := range k.behind {
		for _, info := range uniques {
			if _, early := ahead[info.Identity]; early {
				k.lost[column] = append(k.lost[column], info.Name)
				k.dropped[info.Identity] = struct{}{}
			}
		}
	}
	released.Indexes = slices.DeleteFunc(released.Indexes, k.writes)
	released.Constraints = slices.DeleteFunc(released.Constraints, func(info difftypes.ConstraintRemovalInfo) bool {
		_, held := k.dropped[constraintscope.Identity(k.semantics, info.TableName, info.Name)]
		return held
	})
	return released
}

func (k autoIncrementKeys) uniqueOver(kind string, columns []string, column string) bool {
	return strings.EqualFold(kind, "UNIQUE") && len(columns) > 0 && k.sameColumn(columns[0], column)
}

func (k autoIncrementKeys) sameKeyName(a, b string) bool {
	return k.semantics.IndexIdentityKey(a) == k.semantics.IndexIdentityKey(b)
}

func (k autoIncrementKeys) sameColumn(a, b string) bool {
	return a != "" && k.semantics.ColumnIdentityKey(a) == k.semantics.ColumnIdentityKey(b)
}

// gainsAKey reports a table one of whose added columns takes its key with it.
func (k autoIncrementKeys) gainsAKey(table *difftypes.TableDiff) bool {
	return slices.ContainsFunc(table.ColumnsAdded, func(field schemamodel.Field) bool {
		_, ok := k.gained[k.key(table.TableName, field.Name)]
		return ok
	})
}

// writes reports an index one of these statements holds.
func (k autoIncrementKeys) writes(ref difftypes.IndexRef) bool {
	_, ok := k.written[ref]
	return ok
}

// withoutAutoIncrementKeys is the constraint additions of diff but the UNIQUE constraints a
// column's statement wrote already, each marked as handled in state.
func (p *Planner) withoutAutoIncrementKeys(diff *difftypes.SchemaDiff, state constraintPlanState) difftypes.ConstraintAdditions {
	keys := p.autoIncrementKeysOf(diff)
	return slices.DeleteFunc(slices.Clone(diff.ConstraintsAdded), func(add difftypes.ConstraintAdditionInfo) bool {
		_, written := keys.added[constraintscope.Identity(keys.semantics, add.TableName, add.Name)]
		if written {
			state.handled[state.semantics.IndexIdentityKey(add.Name)] = struct{}{}
		}
		return written
	})
}

// gainedBy is what a statement over column has to hold for the key it adds.
func (k autoIncrementKeys) gainedBy(table, column string, taken *takeoverLedger) ([]ast.AlterOperation, bool) {
	gained, ok := k.gained[k.key(table, column)]
	if !ok {
		return nil, false
	}
	return gained.operations(taken), true
}

// addToNewTable puts the keys creation's columns take into its CREATE TABLE.
func (k autoIncrementKeys) addToNewTable(table *ast.CreateTableNode, creation difftypes.TableCreation) {
	for _, field := range creation.Fields {
		gained := k.gained[k.key(creation.Table.QualifiedName(), field.Name)]
		if gained.index != nil {
			table.Indexes = append(table.Indexes, gained.index)
		}
		if gained.constraint != nil {
			table.AddConstraint(gained.constraint)
		}
	}
}

// droppedWith is the drops a statement dropping column has to hold.
func (k autoIncrementKeys) droppedWith(table, column string) []ast.AlterOperation {
	names := k.lost[k.key(table, column)]
	operations := make([]ast.AlterOperation, 0, len(names))
	for _, name := range names {
		operations = append(operations, dropKeyOperation(name))
	}
	return operations
}

// dropKeyOperation is the clause that drops the key called name. A plain index is dropped as a
// unique key's is: DROP INDEX, in a clause.
func dropKeyOperation(name string) ast.AlterOperation {
	return &ast.DropConstraintOperation{ConstraintName: name, Unique: true}
}

func indexOfChange(change difftypes.IndexChange) *ast.IndexNode {
	index := modelast.FromIndex(change.Index)
	index.Table = change.TableName
	index.IfNotExists = false
	return index
}

// firstColumnOfIndex is the column a key has to start with to count as a column's key.
func firstColumnOfIndex(index schemamodel.Index) string {
	if len(index.Parts) > 0 {
		return index.Parts[0].Name
	}
	if len(index.Fields) > 0 {
		return index.Fields[0]
	}
	return ""
}

// primaryKeyStartsWith reports a PRIMARY KEY among constraints that is the key of column. One
// that lists the column behind another is not: `PRIMARY KEY (id, seq)` over an AUTO_INCREMENT
// seq answers 1075 on MySQL 8.4 and MariaDB 11.8.
func (k autoIncrementKeys) primaryKeyStartsWith(constraints []schemamodel.Constraint, column string) bool {
	return slices.ContainsFunc(constraints, func(constraint schemamodel.Constraint) bool {
		return isPrimaryKeyConstraint(constraint) && len(constraint.Columns) > 0 && k.sameColumn(constraint.Columns[0], column)
	})
}

// oneStatement is an ALTER TABLE whose operations hold only together.
func oneStatement(table string, operations ...ast.AlterOperation) *ast.AlterTableNode {
	return &ast.AlterTableNode{Name: table, Operations: operations, OneStatement: slices.Clone(operations)}
}
