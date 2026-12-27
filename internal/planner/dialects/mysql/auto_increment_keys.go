package mysql

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/constraintscope"
	"ptah.run/internal/indexscope"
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
//
// A column needs one key at a time, so a key joins only where the column has no other one at
// that moment. A key that need not join keeps its own statement, which reads the other columns
// it lists after the plan has changed them.
type autoIncrementKeys struct {
	semantics identifier.Semantics
	// gained is, for each column that becomes AUTO_INCREMENT without a key, the one addition
	// that gives it its key. lost is, for each column that goes or stops being AUTO_INCREMENT,
	// the removed keys its statement drops.
	gained map[string]gainedKey
	lost   map[string][]currentKey
	// added is every key gained adds, and dropped every one these statements drop, for the
	// steps that would otherwise write them. A UNIQUE constraint is an index of its name on
	// both servers, so one reference names either.
	added, dropped map[difftypes.IndexRef]struct{}
	// starts is, for each table whose column becomes AUTO_INCREMENT under the primary key the
	// plan gives the table, the statement that makes it so, behind its comment. The statement
	// that replaces the key takes it over; see [autoIncrementKeys.startsWithPrimaryKey].
	starts map[string][]ast.Node
	// stopsWithPrimary records a counter that stops in its primary-key replacement.
	stopsWithPrimary map[string]bool
	// behindKeys is, for each table, the column changes that wait for the plan to drop the keys
	// over the columns; see [Planner.behindTheirKeys].
	behindKeys map[string][]ast.Node
}

// gainedKey is one key an AUTO_INCREMENT column takes: a plain index or a UNIQUE constraint
// over columns.
type gainedKey struct {
	index      *ast.IndexNode
	constraint *ast.ConstraintNode
	columns    []string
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

// currentKey is a key a table holds before the plan runs.
type currentKey struct {
	ref     difftypes.IndexRef
	columns []string
	primary bool
	// partly says the read could not name each part of the key, so the first of columns may
	// not be the first part.
	partly bool
}

// autoIncrementKeysOf answers the keys of this kind diff adds on the MySQL family, and none on
// the other dialects of this planner. [Planner.holdAutoIncrementKeys] adds the ones it drops.
func (p *Planner) autoIncrementKeysOf(diff *difftypes.SchemaDiff) autoIncrementKeys {
	keys := autoIncrementKeys{
		semantics:        diff.EffectiveIdentifierSemantics(p.targetDialect()),
		gained:           make(map[string]gainedKey),
		lost:             make(map[string][]currentKey),
		added:            make(map[difftypes.IndexRef]struct{}),
		dropped:          make(map[difftypes.IndexRef]struct{}),
		starts:           make(map[string][]ast.Node),
		stopsWithPrimary: make(map[string]bool),
		behindKeys:       make(map[string][]ast.Node),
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
				p.gainAddedCounterPrimaryKey(keys, diff, table.TableName, field.Name)
			}
		}
		for _, column := range table.ColumnsModified {
			if startsCounting(column) && !keys.keepsAKey(diff, table, column.ColumnName) &&
				len(primaryKeyWrittenWithItsColumn(diff, table.TableName, column.ColumnName, keys.semantics).Columns) == 0 {
				p.gainAutoIncrementKey(keys, diff, table.TableName, column.ColumnName)
			}
		}
	}
	return keys
}

func (k autoIncrementKeys) primaryKeysDroppedByStopping(diff *difftypes.SchemaDiff, dialect string) map[constraintHostKey]struct{} {
	released := keyrelease.PrimaryKeysBehindAutoIncrement(diff, dialect)
	released.Constraints = slices.DeleteFunc(released.Constraints, func(drop difftypes.ConstraintRemovalInfo) bool {
		return k.stopsWithPrimary[k.tableKey(drop.TableName)]
	})
	return released.ConstraintSet()
}

// gainAddedCounterPrimaryKey joins an added counter to its composite key.
// A MODIFY COLUMN can wait for the primary-key phase, but the added column
// has to exist for subsequent indexes and therefore needs the key with it.
func (p *Planner) gainAddedCounterPrimaryKey(keys autoIncrementKeys, diff *difftypes.SchemaDiff, table, column string) {
	if _, gained := keys.gained[keys.key(table, column)]; gained || removesPrimaryKeyOf(diff, table, keys.semantics) {
		return
	}
	for _, add := range diff.ConstraintsAdded {
		if add.Type == "PRIMARY KEY" && keys.tableKey(add.TableName) == keys.tableKey(table) && keys.startsWith(add.Columns, column) {
			keys.gained[keys.key(table, column)] = gainedKey{constraint: p.primaryKeyAdditionNode(diff, add), columns: add.Columns, replaces: add.Replaces}
			keys.added[keys.identity(difftypes.IndexRef{Name: add.Name, TableName: table})] = struct{}{}
			return
		}
	}
}

func startsCounting(column difftypes.ColumnDiff) bool {
	return column.Changes["auto_increment"] == "false -> true"
}

func stopsCounting(column difftypes.ColumnDiff) bool {
	return column.Changes["auto_increment"] == "true -> false"
}

func (k autoIncrementKeys) key(table, column string) string {
	return k.tableKey(table) + "\x00" + k.semantics.ColumnIdentityKey(column)
}

func (k autoIncrementKeys) tableKey(table string) string {
	return k.semantics.QualifiedTableIdentityKey(table)
}

func (k autoIncrementKeys) identity(ref difftypes.IndexRef) difftypes.IndexRef {
	return indexscope.IdentityKeyWithSemantics(k.semantics, ref)
}

// gainAutoIncrementKey records the first addition of diff that starts with column of table as
// the key the column's statement writes: an index, or else a UNIQUE constraint. One is enough,
// and the others keep a statement of their own.
func (p *Planner) gainAutoIncrementKey(keys autoIncrementKeys, diff *difftypes.SchemaDiff, table, column string) {
	gain := func(name string, key gainedKey) {
		renewed := keys.removalsNamed(diff, table, name)
		for _, ref := range renewed {
			keys.dropped[keys.identity(ref)] = struct{}{}
		}
		key.replaces = slices.Concat(key.replaces, renewed)
		keys.gained[keys.key(table, column)] = key
		keys.added[keys.identity(difftypes.IndexRef{Name: name, TableName: table})] = struct{}{}
	}
	for _, change := range diff.IndexesAdded {
		if keys.tableKey(change.TableName) == keys.tableKey(table) && keys.sameColumn(firstColumnOfIndex(change.Index), column) {
			gain(change.Index.Name, gainedKey{
				index: indexOfChange(change), columns: columnsOfIndex(change.Index), replaces: change.Replaces,
			})
			return
		}
	}
	for _, add := range diff.ConstraintsAdded {
		if keys.tableKey(add.TableName) == keys.tableKey(table) && strings.EqualFold(add.Type, "UNIQUE") && keys.startsWith(add.Columns, column) {
			gain(add.Name, gainedKey{constraint: p.constraintAdditionNode(add), columns: add.Columns, replaces: add.Replaces})
			return
		}
	}
}

// removalsNamed answers the removals of diff from table under name: at most one, as the server has
// one key of a name.
func (k autoIncrementKeys) removalsNamed(diff *difftypes.SchemaDiff, table, name string) []difftypes.IndexRef {
	return slices.DeleteFunc(k.removals(diff, table), func(ref difftypes.IndexRef) bool { return !k.sameKeyName(ref.Name, name) })
}

// removals answers the indexes and the UNIQUE constraints diff removes from table.
func (k autoIncrementKeys) removals(diff *difftypes.SchemaDiff, table string) []difftypes.IndexRef {
	var removals []difftypes.IndexRef
	for _, ref := range diff.IndexRemovals() {
		if k.tableKey(ref.TableName) == k.tableKey(table) {
			removals = append(removals, ref)
		}
	}
	for _, info := range diff.ConstraintsRemoved {
		if strings.EqualFold(info.Type, "UNIQUE") && k.tableKey(info.TableName) == k.tableKey(table) {
			removals = append(removals, difftypes.IndexRef{Name: info.Name, TableName: info.TableName})
		}
	}
	return removals
}

// keysOver answers the keys of table that start with column: the ones the comparison read, and
// the ones diff removes, whose removal says what they list.
func (k autoIncrementKeys) keysOver(diff *difftypes.SchemaDiff, table *difftypes.TableDiff, column string) []currentKey {
	return slices.DeleteFunc(k.keysOf(diff, table), func(key currentKey) bool { return !k.startsWith(key.columns, column) })
}

// keysOf answers the keys and the indexes of table; see [autoIncrementKeys.keysOver].
func (k autoIncrementKeys) keysOf(diff *difftypes.SchemaDiff, table *difftypes.TableDiff) []currentKey {
	var keys []currentKey
	add := func(key currentKey) {
		key.ref.TableName = table.TableName
		if !slices.ContainsFunc(keys, func(known currentKey) bool {
			return known.primary && key.primary || !known.primary && !key.primary && k.sameKeyName(known.ref.Name, key.ref.Name)
		}) {
			keys = append(keys, key)
		}
	}
	for i := range table.Current.Indexes {
		index := &table.Current.Indexes[i]
		add(currentKey{
			ref: difftypes.IndexRef{Name: index.Name}, columns: index.Columns, primary: index.IsPrimary, partly: index.KeyPartsIncomplete,
		})
	}
	for i := range table.Current.Constraints {
		held := &table.Current.Constraints[i]
		if isKeyType(held.Type) {
			add(currentKey{
				ref: difftypes.IndexRef{Name: held.Name}, columns: held.ColumnNamesOrDefault(), primary: isPrimaryKeyKind(held.Type),
			})
		}
	}
	for _, info := range diff.ConstraintsRemoved {
		if isKeyType(info.Type) && k.tableKey(info.TableName) == k.tableKey(table.TableName) {
			add(currentKey{ref: difftypes.IndexRef{Name: info.Name}, columns: info.Columns, primary: isPrimaryKeyKind(info.Type)})
		}
	}
	return keys
}

// replacesCounterKey reports a UNIQUE addition under which an existing
// AUTO_INCREMENT column remains keyed after its old key leaves.
func (k autoIncrementKeys) replacesCounterKey(diff *difftypes.SchemaDiff, addition difftypes.ConstraintAdditionInfo) bool {
	if len(addition.Columns) == 0 {
		return false
	}
	column := addition.Columns[0]
	for _, table := range diff.TablesModified {
		if k.tableKey(table.TableName) != k.tableKey(addition.TableName) {
			continue
		}
		return k.holdsCounter(&table, column) && !k.keepsAKey(diff, &table, column)
	}
	for _, observed := range diff.ObservedConstraintHosts {
		if k.tableKey(observed.Table.QualifiedName()) == k.tableKey(addition.TableName) {
			table := difftypes.TableDiff{TableName: addition.TableName, Current: observed}
			return k.holdsCounter(&table, column) && !k.keepsAKey(diff, &table, column)
		}
	}
	return false
}

func (k autoIncrementKeys) holdsCounter(table *difftypes.TableDiff, column string) bool {
	return slices.ContainsFunc(table.Current.Table.Columns, func(held catalog.Column) bool {
		return held.IsAutoIncrement && k.sameColumn(held.Name, column)
	})
}

// keepsAKey reports a column that starts a key of table the plan does not remove. MODIFY
// COLUMN can make it AUTO_INCREMENT as it is.
func (k autoIncrementKeys) keepsAKey(diff *difftypes.SchemaDiff, table *difftypes.TableDiff, column string) bool {
	return slices.ContainsFunc(k.keysOver(diff, table, column), func(key currentKey) bool {
		return !key.partly && !k.leaves(diff, table, key)
	})
}

// leaves reports a key of table that diff removes, also where it adds one under the name.
func (k autoIncrementKeys) leaves(diff *difftypes.SchemaDiff, table *difftypes.TableDiff, key currentKey) bool {
	if key.primary {
		return removesPrimaryKeyOf(diff, table.TableName, k.semantics)
	}
	return len(k.removalsNamed(diff, table.TableName, key.ref.Name)) > 0
}

// holdAutoIncrementKeys records in keys what the statements that take an AUTO_INCREMENT column
// away, or its AUTO_INCREMENT, drop with it. It answers released, the removals the plan runs
// ahead of its column changes, without these and without a primary key such a column gives up,
// and the statements that have to run before the released ones; see [Planner.stopCounting].
//
// The keys that go ahead include every key the column has, or all but one a later statement
// needs, so the first is only held back where the column would be left with none.
func (p *Planner) holdAutoIncrementKeys(
	diff *difftypes.SchemaDiff,
	keys autoIncrementKeys,
	released keyrelease.Releases,
	taken *takeoverLedger,
) (keyrelease.Releases, []ast.Node) {
	if !p.isMySQLFamily() {
		return released, nil
	}
	released = released.Without(keyrelease.PrimaryKeysBehindAutoIncrement(diff, p.targetDialect()))
	ahead := keys.releasedAhead(released)
	var stops []ast.Node
	for i := range diff.TablesModified {
		table := &diff.TablesModified[i]
		for _, column := range table.ColumnsModified {
			if stopsCounting(column) {
				keys.lose(table.TableName, column.ColumnName, keys.droppedWithChange(diff, table, column, ahead))
			}
		}
		for _, field := range table.ColumnsRemoved {
			if !field.AutoInc {
				continue
			}
			held, kept := p.droppedWithRemoval(diff, keys, table, field.Name, ahead)
			if kept && !keys.stopsFirst(diff, table, field.Name, held) {
				keys.lose(table.TableName, field.Name, held)
				continue
			}
			stops = append(stops, p.stopCounting(diff, table.TableName, field, taken.drops(refsOf(held)))...)
			keys.markDropped(held)
			if slices.ContainsFunc(table.ColumnsModified, gainsAutoIncrementKey) {
				// The MODIFY COLUMN of the column that takes the counter writes the primary
				// key too, and a table has one.
				released = released.With(keyrelease.Releases{Constraints: keys.primaryKeyOf(diff, table.TableName, field)})
			}
		}
	}
	released.Indexes = slices.DeleteFunc(released.Indexes, keys.drops)
	released.Constraints = slices.DeleteFunc(released.Constraints, keys.dropsConstraint)
	return released, stops
}

// releasedAhead answers whether released drops a key ahead of the column changes.
func (k autoIncrementKeys) releasedAhead(released keyrelease.Releases) func(currentKey) bool {
	gone := make(map[difftypes.IndexRef]struct{})
	primary := make(map[string]struct{})
	for _, ref := range released.Indexes {
		gone[k.identity(ref)] = struct{}{}
	}
	for _, info := range released.Constraints {
		if isPrimaryKeyKind(info.Type) {
			primary[k.tableKey(info.TableName)] = struct{}{}
			continue
		}
		gone[k.identity(difftypes.IndexRef{Name: info.Name, TableName: info.TableName})] = struct{}{}
	}
	return func(key currentKey) bool {
		if key.primary {
			_, early := primary[k.tableKey(key.ref.TableName)]
			return early
		}
		_, early := gone[k.identity(key.ref)]
		return early
	}
}

// droppedWithChange answers the removed keys the MODIFY COLUMN of a column that stops being
// AUTO_INCREMENT drops: its plain indexes, and where that leaves it without a key ahead of the
// statement, the narrowest key the plan drops early. A UNIQUE constraint keeps its place after
// the column change otherwise, where another key a foreign key needs is already in. A column
// that gives up the primary key too has it until its own statements.
func (k autoIncrementKeys) droppedWithChange(
	diff *difftypes.SchemaDiff,
	table *difftypes.TableDiff,
	column difftypes.ColumnDiff,
	ahead func(currentKey) bool,
) []currentKey {
	over := k.keysOver(diff, table, column.ColumnName)
	var held []currentKey
	if !keyrelease.GivesUpAutoIncrementKey(column) {
		held = slices.DeleteFunc(slices.Clone(over), func(key currentKey) bool { return key.primary || !k.removesIndex(diff, key) })
	}
	if len(held) > 0 || slices.ContainsFunc(over, func(key currentKey) bool { return !key.partly && !ahead(key) }) {
		return held
	}
	return narrowest(over)
}

// droppedWithRemoval answers the removed key the DROP COLUMN of an AUTO_INCREMENT column drops,
// and whether the column has a key until then: that one, a primary key the plan does not drop
// early, a key it does not drop at all, or the column's own key, which the server drops with
// it. The narrowest removed key joins the statement where the column has no other.
func (p *Planner) droppedWithRemoval(
	diff *difftypes.SchemaDiff,
	keys autoIncrementKeys,
	table *difftypes.TableDiff,
	column string,
	ahead func(currentKey) bool,
) (held []currentKey, kept bool) {
	withColumn := keyrelease.DroppedWithColumns(diff, p.targetDialect())
	over := keys.keysOver(diff, table, column)
	if len(over) == 0 || slices.ContainsFunc(over, func(key currentKey) bool {
		if key.primary {
			return !ahead(key)
		}
		_, own := withColumn[constraintscope.Identity(keys.semantics, key.ref.TableName, key.ref.Name)]
		return own || len(keys.removalsNamed(diff, table.TableName, key.ref.Name)) == 0
	}) {
		return nil, true
	}
	held = narrowest(over)
	return held, len(held) > 0
}

// narrowest answers the key of keys, but a primary key, over the fewest columns. A key over
// the column alone ties no other column to the statement.
func narrowest(keys []currentKey) []currentKey {
	keys = slices.DeleteFunc(slices.Clone(keys), func(key currentKey) bool { return key.primary })
	if len(keys) == 0 {
		return nil
	}
	return []currentKey{slices.MinFunc(keys, func(a, b currentKey) int { return cmp.Compare(len(a.columns), len(b.columns)) })}
}

// stopsFirst reports an AUTO_INCREMENT column table drops that has a key until then and still
// cannot keep its AUTO_INCREMENT that long: another column of the table takes the counter, or
// one of the keys its statement drops lists a column the plan changes earlier. MySQL answers
// 1170 to `MODIFY COLUMN w TEXT` under a key over w, and MariaDB answers 1072 to the drop of a
// column under a key over several. A column that no primary key change holds back drops ahead
// of the others its key lists instead; see [autoIncrementKeys.columnRemovals].
func (k autoIncrementKeys) stopsFirst(diff *difftypes.SchemaDiff, table *difftypes.TableDiff, column string, held []currentKey) bool {
	if gainsCounter(table) {
		return true
	}
	waits := slices.ContainsFunc(k.primaryKeyRemovals(diff, table.TableName), func(info difftypes.ConstraintRemovalInfo) bool {
		return k.lists(info.Columns, column)
	})
	return slices.ContainsFunc(held, func(key currentKey) bool {
		return slices.ContainsFunc(table.ColumnsModified, func(change difftypes.ColumnDiff) bool { return k.lists(key.columns, change.ColumnName) }) ||
			waits && k.listsAnotherRemoved(table, key, column)
	})
}

// primaryKeyRemovals answers the primary key diff removes from table.
func (k autoIncrementKeys) primaryKeyRemovals(diff *difftypes.SchemaDiff, table string) []difftypes.ConstraintRemovalInfo {
	var removals []difftypes.ConstraintRemovalInfo
	for _, info := range diff.ConstraintsRemoved {
		if isPrimaryKeyKind(info.Type) && k.tableKey(info.TableName) == k.tableKey(table) {
			info.Identity = constraintscope.Identity(k.semantics, info.TableName, info.Name)
			removals = append(removals, info)
		}
	}
	return removals
}

// primaryKeyOf answers the primary key of table that goes with field, a column the plan drops.
// The server drops the key of one column with the column, so the diff can leave it out.
func (k autoIncrementKeys) primaryKeyOf(diff *difftypes.SchemaDiff, table string, field schemamodel.Field) []difftypes.ConstraintRemovalInfo {
	if removals := k.primaryKeyRemovals(diff, table); len(removals) > 0 || !field.Primary {
		return removals
	}
	return []difftypes.ConstraintRemovalInfo{{
		Name: "PRIMARY", TableName: table, Type: "PRIMARY KEY", Columns: []string{field.Name},
		Identity: constraintscope.Identity(k.semantics, table, "PRIMARY"),
	}}
}

// gainsCounter reports a table another column of which becomes AUTO_INCREMENT. Both servers
// take one such column per table.
func gainsCounter(table *difftypes.TableDiff) bool {
	return slices.ContainsFunc(table.ColumnsAdded, func(field schemamodel.Field) bool { return field.AutoInc }) ||
		slices.ContainsFunc(table.ColumnsModified, startsCounting)
}

// stopCounting takes AUTO_INCREMENT off a column the plan drops later, in the statement that
// holds drops, the drops of its keys. From there on the column is like any other.
func (p *Planner) stopCounting(diff *difftypes.SchemaDiff, table string, field schemamodel.Field, drops []ast.AlterOperation) []ast.Node {
	field.AutoInc, field.Primary, field.Unique, field.Nullable = false, false, false, false
	modify := &ast.ModifyColumnOperation{
		Column: modelast.FromField(field, diff.DeclaredUserTypes.Enums, p.targetDialect()), HasChanged: true,
	}
	statement := &ast.AlterTableNode{Name: table, Operations: []ast.AlterOperation{modify}}
	if len(drops) > 0 {
		statement = oneStatement(table, append(drops, modify)...)
	}
	return []ast.Node{
		ast.NewDescriptiveComment(fmt.Sprintf("Modify column %s.%s: auto_increment: true -> false", table, field.Name)), statement,
	}
}

func (k autoIncrementKeys) lose(table, column string, held []currentKey) {
	if len(held) > 0 {
		k.lost[k.key(table, column)] = held
		k.markDropped(held)
	}
}

func (k autoIncrementKeys) markDropped(held []currentKey) {
	for _, ref := range refsOf(held) {
		k.dropped[k.identity(ref)] = struct{}{}
	}
}

func refsOf(keys []currentKey) []difftypes.IndexRef {
	refs := make([]difftypes.IndexRef, 0, len(keys))
	for _, key := range keys {
		refs = append(refs, key.ref)
	}
	return refs
}

// removesIndex reports a key diff removes as an index.
func (k autoIncrementKeys) removesIndex(diff *difftypes.SchemaDiff, key currentKey) bool {
	return slices.ContainsFunc(diff.IndexRemovals(), func(ref difftypes.IndexRef) bool { return k.identity(ref) == k.identity(key.ref) })
}

func (k autoIncrementKeys) startsWith(columns []string, column string) bool {
	return len(columns) > 0 && k.sameColumn(columns[0], column)
}

func (k autoIncrementKeys) lists(columns []string, column string) bool {
	return slices.ContainsFunc(columns, func(listed string) bool { return k.sameColumn(listed, column) })
}

// listsAnotherRemoved reports a key over column that lists another column table drops.
func (k autoIncrementKeys) listsAnotherRemoved(table *difftypes.TableDiff, key currentKey, column string) bool {
	return slices.ContainsFunc(table.ColumnsRemoved, func(field schemamodel.Field) bool {
		return !k.sameColumn(field.Name, column) && k.lists(key.columns, field.Name)
	})
}

// columnRemovals answers the columns table drops in the order the plan drops them: an
// AUTO_INCREMENT column whose statement drops a key goes ahead of the others, which that key
// can list, and the others keep their order.
func (k autoIncrementKeys) columnRemovals(table *difftypes.TableDiff) difftypes.ColumnChanges {
	first := func(field schemamodel.Field) bool { return len(k.lost[k.key(table.TableName, field.Name)]) > 0 }
	return slices.Concat(
		slices.DeleteFunc(slices.Clone(table.ColumnsRemoved), func(field schemamodel.Field) bool { return !first(field) }),
		slices.DeleteFunc(slices.Clone(table.ColumnsRemoved), first),
	)
}

// columnChanges answers the column changes of table in the order the plan writes them: the
// ones ahead of the columns it adds, and the ones after them. A column gives AUTO_INCREMENT up
// before another one takes it, and takes it after the other columns of its key have changed. A
// change goes ahead of the added columns only where one of them needs it: an added column that
// takes the counter or the primary key from a column of the table, or whose key lists a column
// that changes.
func (k autoIncrementKeys) columnChanges(table *difftypes.TableDiff) (ahead, after []difftypes.ColumnDiff) {
	takes := slices.ContainsFunc(table.ColumnsAdded, func(field schemamodel.Field) bool { return field.AutoInc || field.Primary })
	var stops, others, starts []difftypes.ColumnDiff
	for _, column := range table.ColumnsModified {
		switch {
		case takes && stopsCounting(column) || k.addedKeyLists(table, column.ColumnName):
			ahead = append(ahead, column)
		case stopsCounting(column):
			stops = append(stops, column)
		case startsCounting(column):
			starts = append(starts, column)
		default:
			others = append(others, column)
		}
	}
	return ahead, slices.Concat(stops, others, starts)
}

// addedKeyLists reports a column in the key a column table adds takes.
func (k autoIncrementKeys) addedKeyLists(table *difftypes.TableDiff, column string) bool {
	return slices.ContainsFunc(table.ColumnsAdded, func(field schemamodel.Field) bool {
		return k.lists(k.gained[k.key(table.TableName, field.Name)].columns, column)
	})
}

// startsWithPrimaryKey reports a column of table that becomes AUTO_INCREMENT and has no key
// but the primary key the plan gives the table, in a statement of its own after the column
// changes: `PRIMARY KEY (seq, id)`, or a key over seq alone that the declaration writes beside
// the columns. MODIFY COLUMN answers 1075 ahead of that statement, so it goes into it,
// `DROP PRIMARY KEY, MODIFY COLUMN seq ... AUTO_INCREMENT, ADD PRIMARY KEY (seq, id)`.
func (p *Planner) startsWithPrimaryKey(diff *difftypes.SchemaDiff, keys autoIncrementKeys, table *difftypes.TableDiff, column difftypes.ColumnDiff) bool {
	if _, gained := keys.gained[keys.key(table.TableName, column.ColumnName)]; gained || !startsCounting(column) || keys.keepsAKey(diff, table, column.ColumnName) {
		return false
	}
	return slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return keys.tableKey(add.TableName) == keys.tableKey(table.TableName) && keys.startsWith(add.Columns, column.ColumnName) &&
			p.replacesKeyInOneStatement(diff, add)
	})
}

// splitStart splits the change of a column that [Planner.startsWithPrimaryKey] finds into what
// the plan changes with the other columns and the AUTO_INCREMENT that waits for the key.
func splitStart(column difftypes.ColumnDiff) (others, start difftypes.ColumnDiff) {
	others, start = column, column
	others.Changes = maps.Clone(column.Changes)
	delete(others.Changes, "auto_increment")
	others.Desired.AutoInc = false
	start.Changes = map[string]string{"auto_increment": column.Changes["auto_increment"]}
	start.Desired.Nullable = false
	return others, start
}

// withStart puts into alter, the statement that gives table its primary key, the change that
// makes the first column of the key AUTO_INCREMENT, ahead of the addition alter ends with. It
// answers the comment that goes before the statement.
func (k autoIncrementKeys) withStart(table string, alter *ast.AlterTableNode) (comments []ast.Node) {
	start := k.starts[k.tableKey(table)]
	if len(start) == 0 {
		return nil
	}
	for _, node := range start {
		if modify, ok := node.(*ast.AlterTableNode); ok {
			addition := len(alter.Operations) - 1
			alter.Operations = slices.Insert(alter.Operations, addition, modify.Operations...)
			continue
		}
		comments = append(comments, node)
	}
	alter.OneStatement = slices.Clone(alter.Operations)
	return comments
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

// adds reports a key one of these statements adds.
func (k autoIncrementKeys) adds(ref difftypes.IndexRef) bool {
	_, ok := k.added[k.identity(ref)]
	return ok
}

// drops reports a key one of these statements drops.
func (k autoIncrementKeys) drops(ref difftypes.IndexRef) bool {
	_, ok := k.dropped[k.identity(ref)]
	return ok
}

func (k autoIncrementKeys) dropsConstraint(info difftypes.ConstraintRemovalInfo) bool {
	return strings.EqualFold(info.Type, "UNIQUE") && k.drops(difftypes.IndexRef{Name: info.Name, TableName: info.TableName})
}

// droppedConstraints keys the UNIQUE constraints of diff these statements drop, which the
// constraint removals leave out.
func (k autoIncrementKeys) droppedConstraints(diff *difftypes.SchemaDiff) map[constraintHostKey]struct{} {
	dropped := make(map[constraintHostKey]struct{})
	for _, info := range diff.ConstraintsRemoved {
		if k.dropsConstraint(info) {
			dropped[constraintscope.Identity(k.semantics, info.TableName, info.Name)] = struct{}{}
		}
	}
	return dropped
}

// withoutAutoIncrementKeys is the constraint additions of diff but the UNIQUE constraints a
// column's statement wrote already, each marked as handled in state.
func (k autoIncrementKeys) withoutAutoIncrementKeys(diff *difftypes.SchemaDiff, state constraintPlanState) difftypes.ConstraintAdditions {
	return slices.DeleteFunc(slices.Clone(diff.ConstraintsAdded), func(add difftypes.ConstraintAdditionInfo) bool {
		written := strings.EqualFold(add.Type, "UNIQUE") && k.adds(difftypes.IndexRef{Name: add.Name, TableName: add.TableName})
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

// droppedWith is the drops the statement over column has to hold. Each counts as dropped in
// taken, so an addition that takes over from one leaves it out.
func (k autoIncrementKeys) droppedWith(table, column string, taken *takeoverLedger) []ast.AlterOperation {
	return taken.drops(refsOf(k.lost[k.key(table, column)]))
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

func columnsOfIndex(index schemamodel.Index) []string {
	if len(index.Parts) == 0 {
		return index.Fields
	}
	columns := make([]string, 0, len(index.Parts))
	for _, part := range index.Parts {
		columns = append(columns, part.Name)
	}
	return columns
}

// primaryKeyStartsWith reports a PRIMARY KEY among constraints that is the key of column. One
// that lists the column behind another is not: `PRIMARY KEY (id, seq)` over an AUTO_INCREMENT
// seq answers 1075 on MySQL 8.4 and MariaDB 11.8.
func (k autoIncrementKeys) primaryKeyStartsWith(constraints []schemamodel.Constraint, column string) bool {
	return slices.ContainsFunc(constraints, func(constraint schemamodel.Constraint) bool {
		return isPrimaryKeyConstraint(constraint) && k.startsWith(constraint.Columns, column)
	})
}

// oneStatement is an ALTER TABLE whose operations hold only together.
func oneStatement(table string, operations ...ast.AlterOperation) *ast.AlterTableNode {
	return &ast.AlterTableNode{Name: table, Operations: operations, OneStatement: slices.Clone(operations)}
}
