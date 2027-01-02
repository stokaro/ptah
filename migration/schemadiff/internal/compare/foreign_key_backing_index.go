package compare

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/indexscope"
	"ptah.run/internal/mysqlindex"
	"ptah.run/internal/mysqlname"
)

// ForeignKeyBackingIndexesLeaving adds to the removed indexes the one the server
// built for each foreign key the plan removes, on a target whose server keeps that
// index after the key is gone. While the key stands the comparison leaves the index
// to it. Measured on MySQL 8.4 and MariaDB 12.3, DROP FOREIGN KEY leaves the index,
// the comparison then finds an index nobody declares, and the next run plans
// DROP INDEX, so a plan that removes a foreign key could not converge in one run.
//
// An index stays when the declaration holds it, when a foreign key the plan adds is
// built on it, and when its table leaves anyway. The index of a UNIQUE constraint is
// not the key's, whatever its name is: the constraint stays or leaves by its own
// declaration. A foreign key the plan keeps may
// stand on it too, and [ForeignKeyIndexesStaying] gives that key an index of its own.
// It runs after the constraints are compared.
func ForeignKeyBackingIndexesLeaving(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	foreignKeys schemacomparison.ForeignKeyIndexes,
	dialect string,
	semantics identifier.Semantics,
) {
	// Spanner reports a backing index too, and drops it with the key.
	if foreignKeyNamingOf(dialect) != descriptor.ForeignKeyNamingTableNumbered {
		return
	}
	if foreignKeys == nil || database == nil || len(diff.ForeignKeysRemovedWithTables) == 0 {
		return
	}
	described, _ := platform.Lookup(dialect)
	removed := make(map[difftypes.ConstraintIdentity]bool, len(diff.ForeignKeysRemovedWithTables))
	for _, info := range diff.ForeignKeysRemovedWithTables {
		removed[info.Identity] = true
	}
	declared := generatedIndexIdentities(desired, semantics)
	uniques := uniqueConstraintIndexes(database, semantics)
	for _, constraint := range database.Constraints {
		if !strings.EqualFold(constraint.Type, "FOREIGN KEY") || !removed[constraintIdentity(constraint.QualifiedTableName(), constraint.Name, semantics)] {
			continue
		}
		for _, backing := range foreignKeys.BackingIndexes(database, constraint, semantics) {
			ref := difftypes.IndexRef{Name: backing.Name, TableName: backing.QualifiedTableName()}
			identity := indexscope.IdentityKeyWithSemantics(semantics, ref)
			_, isDeclared := declared[identity]
			if isDeclared || uniques[identity] || tableLeaves(diff, ref.TableName, semantics) || addedForeignKeyUses(diff, backing, semantics, described.IndexNaming) ||
				columnsLeave(diff, backing, semantics) ||
				slices.ContainsFunc(diff.IndexesRemoved, func(other difftypes.IndexRef) bool {
					return indexscope.IdentityKeyWithSemantics(semantics, other) == identity
				}) {
				continue
			}
			diff.IndexesRemoved = append(diff.IndexesRemoved, ref)
		}
	}
}

// uniqueConstraintIndexes keys the index of each UNIQUE constraint of database,
// which has the name of the constraint.
func uniqueConstraintIndexes(database *catalog.Database, semantics identifier.Semantics) map[difftypes.IndexRef]bool {
	indexes := make(map[difftypes.IndexRef]bool)
	for _, constraint := range database.Constraints {
		if strings.EqualFold(constraint.Type, "UNIQUE") {
			ref := difftypes.IndexRef{Name: constraint.Name, TableName: constraint.QualifiedTableName()}
			indexes[indexscope.IdentityKeyWithSemantics(semantics, ref)] = true
		}
	}
	return indexes
}

// ForeignKeyBackingIndexesTakenOver writes the index the server built for a foreign
// key into each addition the plan makes that the key can stand on, on a target whose
// server keeps an index for every foreign key: an index, a UNIQUE or PRIMARY KEY
// constraint, the own UNIQUE a column gains; see [difftypes.IndexChange.Replaces].
// Measured on MySQL 8.4 and 26.10 and MariaDB 12.3, any of them over the key's
// columns makes the server drop the index it built by itself, also after DROP FOREIGN
// KEY. A later DROP INDEX of that index then answers Error 1091, and the rollback's
// removal of the addition answers Error 1553 while a key stands on it. An index the
// author named the same way stays, and the catalog cannot tell the two apart, so the
// first statement that adds one of them drops the old index itself.
//
// The index of a key the plan removes is among the removals already; see
// [ForeignKeyBackingIndexesLeaving]. For a key the plan keeps, the index joins them:
// with the addition there, the old one is no longer the key's, and the next
// comparison would plan its removal. An index stays where the declaration holds it,
// where its table leaves, and where the plan adds or changes a foreign key over its
// leading columns, since the server may build the new key an index in its place. It
// runs after [ForeignKeyBackingIndexesLeaving] and before [ForeignKeyIndexesStaying],
// which reads the additions as this leaves them.
func ForeignKeyBackingIndexesTakenOver(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	foreignKeys schemacomparison.ForeignKeyIndexes,
	dialect string,
	semantics identifier.Semantics,
) {
	if foreignKeyNamingOf(dialect) != descriptor.ForeignKeyNamingTableNumbered || foreignKeys == nil || database == nil {
		return
	}
	described, _ := platform.Lookup(dialect)
	declared := generatedIndexIdentities(desired, semantics)
	removedIndexes := make(map[difftypes.IndexRef]bool, len(diff.IndexesRemoved))
	for _, ref := range diff.IndexesRemoved {
		removedIndexes[indexscope.IdentityKeyWithSemantics(semantics, ref)] = true
	}
	removedKeys := make(map[difftypes.ConstraintIdentity]bool, len(diff.ConstraintsRemoved))
	for _, info := range diff.ConstraintsRemoved {
		if strings.EqualFold(info.Type, "FOREIGN KEY") {
			removedKeys[constraintIdentity(info.TableName, info.Name, semantics)] = true
		}
	}
	takenOver := make(map[difftypes.IndexRef]bool)
	for _, key := range database.Constraints {
		if !strings.EqualFold(key.Type, "FOREIGN KEY") || tableLeaves(diff, key.QualifiedTableName(), semantics) {
			continue
		}
		additions := additionsUnder(diff, key, described, semantics)
		if len(additions) == 0 {
			continue
		}
		keyLeaves := removedKeys[constraintIdentity(key.QualifiedTableName(), key.Name, semantics)]
		for _, backing := range foreignKeys.BackingIndexes(database, key, semantics) {
			ref := difftypes.IndexRef{Name: backing.Name, TableName: backing.QualifiedTableName()}
			identity := indexscope.IdentityKeyWithSemantics(semantics, ref)
			_, isDeclared := declared[identity]
			if isDeclared || takenOver[identity] || (keyLeaves && !removedIndexes[identity]) || addedForeignKeyShares(diff, backing, semantics, described.IndexNaming) {
				continue
			}
			if !removedIndexes[identity] {
				diff.IndexesRemoved = append(diff.IndexesRemoved, ref)
				removedIndexes[identity] = true
			}
			for _, replaces := range additions {
				*replaces = append(*replaces, ref)
			}
			takenOver[identity] = true
		}
	}
}

// additionsUnder answers the Replaces of every addition the plan makes on key's table
// that key can stand on, in the order the diff lists them: the own UNIQUE a column
// gains where key is over that column alone, a UNIQUE or PRIMARY KEY constraint
// whose columns begin with key's, and an index that serves key; see [indexServes]. An
// addition that rebuilds a removed index under its own name is left out, as its
// statement drops that index.
func additionsUnder(diff *difftypes.SchemaDiff, key catalog.Constraint, described descriptor.Dialect, semantics identifier.Semantics) []*[]difftypes.IndexRef {
	table := semantics.QualifiedTableIdentityKey(key.QualifiedTableName())
	columns := key.ColumnNamesOrDefault()
	if len(columns) == 0 {
		return nil
	}
	rebuilds := func(name, onTable string) bool {
		ref := indexscope.IdentityKeyWithSemantics(semantics, difftypes.IndexRef{Name: name, TableName: onTable})
		return slices.ContainsFunc(diff.IndexesRemoved, func(removed difftypes.IndexRef) bool {
			return indexscope.IdentityKeyWithSemantics(semantics, removed) == ref
		})
	}
	sameColumns := func(held []string) bool {
		return len(columns) <= len(held) && slices.EqualFunc(held[:len(columns)], columns, func(a, b string) bool {
			return semantics.ColumnIdentityKey(a) == semantics.ColumnIdentityKey(b)
		})
	}
	var additions []*[]difftypes.IndexRef
	for position := range diff.TablesModified {
		tableDiff := &diff.TablesModified[position]
		if semantics.QualifiedTableIdentityKey(tableDiff.TableName) != table || len(columns) != 1 {
			continue
		}
		for columnPosition := range tableDiff.ColumnsModified {
			column := &tableDiff.ColumnsModified[columnPosition]
			if gainsOwnUnique(*column) && semantics.ColumnIdentityKey(column.ColumnName) == semantics.ColumnIdentityKey(columns[0]) {
				additions = append(additions, &column.Replaces)
			}
		}
	}
	for position := range diff.ConstraintsAdded {
		add := &diff.ConstraintsAdded[position]
		if (strings.EqualFold(add.Type, "UNIQUE") || strings.EqualFold(add.Type, "PRIMARY KEY")) &&
			semantics.QualifiedTableIdentityKey(add.TableName) == table && sameColumns(add.Columns) &&
			!rebuilds(add.Name, add.TableName) {
			additions = append(additions, &add.Replaces)
		}
	}
	for position := range diff.IndexesAdded {
		change := &diff.IndexesAdded[position]
		if semantics.QualifiedTableIdentityKey(change.TableName) == table && indexServes(change.Index, columns, described) &&
			!rebuilds(change.Index.Name, change.TableName) {
			additions = append(additions, &change.Replaces)
		}
	}
	return additions
}

// gainsOwnUnique reports whether column changes to carry its own UNIQUE over the raw
// column. A column declaring unique_expr takes its key over an expression instead.
func gainsOwnUnique(column difftypes.ColumnDiff) bool {
	_, changed := column.Changes["unique"]
	return changed && column.Desired.Unique && strings.TrimSpace(column.Desired.UniqueExpr) == ""
}

// indexServes reports whether a foreign key over columns can stand on index: its
// leading parts are those columns, whole and ascending, or descending where the
// dialect's server takes that too; see [descriptor.IndexNaming.DescendingCovers].
func indexServes(index schemamodel.Index, columns []string, described descriptor.Dialect) bool {
	if len(columns) == 0 || mysqlindex.KindOf(index.Type) != mysqlindex.Plain {
		return false
	}
	if len(index.Parts) == 0 {
		return len(columns) <= len(index.Fields) && slices.Equal(index.Fields[:len(columns)], columns)
	}
	if len(columns) > len(index.Parts) {
		return false
	}
	for position, column := range columns {
		part := index.Parts[position]
		if mysqlindex.ForeignKeyColumn(catalog.IndexPart{Name: part.Name, Expr: part.Expr, Prefix: part.Prefix, Desc: part.Desc}, described.IndexNaming) != column {
			return false
		}
	}
	return true
}

// addedForeignKeyShares reports whether a foreign key the plan adds is over the leading
// columns of index, or over columns index leads. The server stands the first on index,
// and builds the second an index of its own that takes the place of one it built.
func addedForeignKeyShares(diff *difftypes.SchemaDiff, index catalog.Index, semantics identifier.Semantics, naming descriptor.IndexNaming) bool {
	parts, known := mysqlindex.ForeignKeyColumns(index, naming)
	if !known {
		return false
	}
	return slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		if !strings.EqualFold(add.Type, "FOREIGN KEY") ||
			semantics.QualifiedTableIdentityKey(add.TableName) != semantics.QualifiedTableIdentityKey(index.QualifiedTableName()) {
			return false
		}
		shorter := min(len(add.Columns), len(parts))
		return shorter > 0 && slices.Equal(add.Columns[:shorter], parts[:shorter])
	})
}

// ForeignKeyIndexesStaying adds an index for each foreign key the plan keeps when the
// plan removes every index the key could stand on, on a target whose server keeps an
// index for every foreign key. Measured on MySQL 8.4 and MariaDB 12.3, DROP INDEX of
// the last such index answers Error 1553, whoever built the index and whatever it is
// called: the index of a key the plan removes that another key shares, an index the
// author named, a unique one. The server takes the drop once another index begins
// with the key's columns.
//
// The removal stays, so the index the declaration leaves out still leaves, and the new
// index goes under the name the server gives the index it builds for the key, so the
// next comparison reads it as the key's. A wider key goes first, because the index it
// gets serves a narrower key over the same leading columns too. A name a live index
// that stays holds keeps the addition out, and the server's refusal names the reason.
// It runs after the constraints and the indexes are compared.
//
// A foreign key an exclude selector keeps out of scope stands on the indexes of its
// table like any other, so it gets an index too: without one, the removal of an index
// the author declared under it answers Error 1553. The selector leaves the index the
// server builds for the key out with it, so the new index leaves the next comparison
// with the key. An index the selector keeps out of scope never leaves, and serves a
// key as one in scope does.
func ForeignKeyIndexesStaying(database *catalog.Database, diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics) {
	if foreignKeyNamingOf(dialect) != descriptor.ForeignKeyNamingTableNumbered || database == nil {
		return
	}
	described, _ := platform.Lookup(dialect)
	removedForeignKeys := make(map[difftypes.ConstraintIdentity]bool, len(diff.ConstraintsRemoved))
	removedIndexesByConstraint := make(map[difftypes.ConstraintIdentity]bool)
	removedUniques := make(map[difftypes.ConstraintIdentity]bool)
	for _, info := range diff.ConstraintsRemoved {
		switch strings.ToUpper(info.Type) {
		case "FOREIGN KEY":
			removedForeignKeys[info.Identity] = true
		case "UNIQUE":
			removedUniques[info.Identity] = true
			removedIndexesByConstraint[info.Identity] = true
		case "PRIMARY KEY":
			removedIndexesByConstraint[info.Identity] = true
		}
	}
	removedIndexes := make(map[difftypes.IndexRef]difftypes.IndexRef, len(diff.IndexesRemoved))
	for _, ref := range diff.IndexesRemoved {
		removedIndexes[indexscope.IdentityKeyWithSemantics(semantics, ref)] = ref
	}
	leaves := func(index catalog.Index) bool {
		identity := indexscope.IdentityKeyWithSemantics(semantics, difftypes.IndexRef{Name: index.Name, TableName: index.QualifiedTableName()})
		_, removed := removedIndexes[identity]
		return removed || removedIndexesByConstraint[constraintIdentity(index.QualifiedTableName(), index.Name, semantics)]
	}
	outOfScope := make(map[difftypes.ConstraintIdentity]bool, len(database.OutOfScope.Constraints))
	for _, key := range database.OutOfScope.Constraints {
		outOfScope[constraintIdentity(key.QualifiedTableName(), key.Name, semantics)] = true
	}
	keys := slices.Concat(database.Constraints, database.OutOfScope.Constraints)
	slices.SortStableFunc(keys, func(a, b catalog.Constraint) int {
		return cmp.Compare(len(b.ColumnNamesOrDefault()), len(a.ColumnNamesOrDefault()))
	})
	added := false
	for _, key := range keys {
		if !strings.EqualFold(key.Type, "FOREIGN KEY") || removedForeignKeys[constraintIdentity(key.QualifiedTableName(), key.Name, semantics)] ||
			tableLeaves(diff, key.QualifiedTableName(), semantics) {
			continue
		}
		under := indexesUnder(database, key, semantics, described.IndexNaming)
		if len(under) == 0 || !allOf(under, leaves) || planAddsIndexUnder(diff, key, described, semantics) {
			continue
		}
		name := keptKeyIndexName(database, key, described, semantics)
		if nameStays(database, key, name, leaves, semantics) {
			continue
		}
		change := difftypes.IndexChange{
			TableName: key.QualifiedTableName(),
			Index:     schemamodel.Index{Name: name, Fields: slices.Clone(key.ColumnNamesOrDefault())},
		}
		if outOfScope[constraintIdentity(key.QualifiedTableName(), key.Name, semantics)] {
			change.Note = outOfScopeKeyNote(key, name, under)
		}
		change.Replaces = replacedUnder(under, removedIndexes, removedUniques, semantics)
		diff.IndexesAdded = append(diff.IndexesAdded, change)
		added = true
	}
	if added {
		diff.SetIndexAdditions(diff.IndexesAdded)
	}
}

// replacedUnder lists the indexes under a key that the plan removes, as an index
// removal or as the removal of a UNIQUE constraint, which the index added for
// the key takes over from.
func replacedUnder(
	under []catalog.Index,
	removedIndexes map[difftypes.IndexRef]difftypes.IndexRef,
	removedUniques map[difftypes.ConstraintIdentity]bool,
	semantics identifier.Semantics,
) []difftypes.IndexRef {
	var replaced []difftypes.IndexRef
	for _, index := range under {
		ref := difftypes.IndexRef{Name: index.Name, TableName: index.QualifiedTableName()}
		if removed, listed := removedIndexes[indexscope.IdentityKeyWithSemantics(semantics, ref)]; listed {
			replaced = append(replaced, removed)
		} else if removedUniques[constraintIdentity(ref.TableName, ref.Name, semantics)] {
			replaced = append(replaced, ref)
		}
	}
	return replaced
}

// outOfScopeKeyNote says why the plan adds index name for key, a foreign key an
// exclude selector keeps out of scope, which the declaration does not show.
func outOfScopeKeyNote(key catalog.Constraint, name string, under []catalog.Index) string {
	names := make([]string, 0, len(under))
	for _, index := range under {
		names = append(names, index.Name)
	}
	return "Add index " + name + " for foreign key " + key.Name + ", which an exclude selector keeps out of scope: " +
		"the server refuses to drop " + strings.Join(names, ", ") + " while the key has no other index"
}

// allOf reports whether every index satisfies leaves.
func allOf(indexes []catalog.Index, leaves func(catalog.Index) bool) bool {
	return !slices.ContainsFunc(indexes, func(index catalog.Index) bool { return !leaves(index) })
}

// nameStays reports whether an index of key's table that the plan leaves holds name.
func nameStays(database *catalog.Database, key catalog.Constraint, name string, leaves func(catalog.Index) bool, semantics identifier.Semantics) bool {
	table := semantics.QualifiedTableIdentityKey(key.QualifiedTableName())
	return slices.ContainsFunc(liveIndexes(database), func(index catalog.Index) bool {
		return semantics.QualifiedTableIdentityKey(index.QualifiedTableName()) == table &&
			semantics.IndexIdentityKey(index.Name) == semantics.IndexIdentityKey(name) && !leaves(index)
	})
}

// liveIndexes returns every index the server holds: those in scope, and those an
// exclude selector keeps out of it, which the plan never removes.
func liveIndexes(database *catalog.Database) []catalog.Index {
	return slices.Concat(database.Indexes, database.OutOfScope.Indexes)
}

// indexesUnder returns the indexes of key's table that begin with key's columns.
func indexesUnder(database *catalog.Database, key catalog.Constraint, semantics identifier.Semantics, naming descriptor.IndexNaming) []catalog.Index {
	table := semantics.QualifiedTableIdentityKey(key.QualifiedTableName())
	var indexes []catalog.Index
	for _, index := range liveIndexes(database) {
		if semantics.QualifiedTableIdentityKey(index.QualifiedTableName()) == table && startsWith(index, key.ColumnNamesOrDefault(), naming) {
			indexes = append(indexes, index)
		}
	}
	return indexes
}

// planAddsIndexUnder reports whether the plan adds an index or a key that begins with
// key's columns on its table. The own UNIQUE a column gains is one, for a key over that
// column alone: the server stands the key on it, and an index added for the key as well
// is one the next comparison removes.
func planAddsIndexUnder(diff *difftypes.SchemaDiff, key catalog.Constraint, described descriptor.Dialect, semantics identifier.Semantics) bool {
	table := semantics.QualifiedTableIdentityKey(key.QualifiedTableName())
	columns := key.ColumnNamesOrDefault()
	begins := func(held []string) bool {
		return len(columns) <= len(held) && slices.Equal(held[:len(columns)], columns)
	}
	return slices.ContainsFunc(diff.IndexesAdded, func(change difftypes.IndexChange) bool {
		return semantics.QualifiedTableIdentityKey(change.TableName) == table && indexServes(change.Index, columns, described)
	}) || slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return !strings.EqualFold(add.Type, "CHECK") && semantics.QualifiedTableIdentityKey(add.TableName) == table && begins(add.Columns)
	}) || (len(columns) == 1 && slices.ContainsFunc(diff.TablesModified, func(tableDiff difftypes.TableDiff) bool {
		return semantics.QualifiedTableIdentityKey(tableDiff.TableName) == table && gainsOwnKey(tableDiff, columns[0], semantics)
	}))
}

// gainsOwnKey reports whether column of tableDiff gains its own UNIQUE, as the
// comparison of the columns recorded it; see [difftypes.TableDiff.ColumnKeyNames].
func gainsOwnKey(tableDiff difftypes.TableDiff, column string, semantics identifier.Semantics) bool {
	for gaining := range tableDiff.ColumnKeyNames {
		if semantics.ColumnIdentityKey(gaining) == semantics.ColumnIdentityKey(column) {
			return true
		}
	}
	return false
}

// keptKeyIndexName names the index for key as the server names the one it builds: the
// key's name for a key written with one, and otherwise the key's first column, with
// the suffix the server adds when that is taken.
func keptKeyIndexName(database *catalog.Database, key catalog.Constraint, described descriptor.Dialect, semantics identifier.Semantics) string {
	if !mysqlname.IsServerForeignKeyName(described.ForeignKeyNameRules, key.TableName, key.Name) {
		return key.Name
	}
	table := semantics.QualifiedTableIdentityKey(key.QualifiedTableName())
	return mysqlname.IndexName(described.IndexNaming.BaseBytes, key.ColumnNamesOrDefault()[0], func(name string) bool {
		return slices.ContainsFunc(liveIndexes(database), func(index catalog.Index) bool {
			return semantics.QualifiedTableIdentityKey(index.QualifiedTableName()) == table &&
				semantics.IndexIdentityKey(index.Name) == semantics.IndexIdentityKey(name)
		})
	})
}

// startsWith reports whether columns lead index, so a foreign key over them can
// stand on it.
func startsWith(index catalog.Index, columns []string, naming descriptor.IndexNaming) bool {
	parts, known := mysqlindex.ForeignKeyColumns(index, naming)
	return known && len(columns) > 0 && len(columns) <= len(parts) && slices.Equal(parts[:len(columns)], columns)
}

// ForeignKeysTakingOverIndexes associates a removed covering index with the
// foreign key that would otherwise bind to it. Drop the index in the same
// ALTER TABLE that adds the key so InnoDB can build a new covering index.
func ForeignKeysTakingOverIndexes(database *catalog.Database, diff *difftypes.SchemaDiff, dialect string, semantics identifier.Semantics) {
	described, _ := platform.Lookup(dialect)
	if described.ForeignKeyNaming != descriptor.ForeignKeyNamingTableNumbered || len(diff.IndexesRemoved)+len(diff.ConstraintsRemoved) == 0 {
		return
	}
	removed := indexscope.NewConflictSetWithSemantics(semantics, diff.IndexRemovals())
	removedUniques := make(map[difftypes.ConstraintIdentity]bool)
	for _, key := range diff.ConstraintsRemoved {
		if strings.EqualFold(key.Type, "UNIQUE") {
			removedUniques[key.Identity] = true
		}
	}
	indexes := indexesAndRemovedUniques(database, removedUniques, semantics)
	replaced := indexscope.NewConflictSetWithSemantics(semantics, diff.IndexAdditions())
	taken := diff.IndexesTakenOver()
	for i := range diff.ConstraintsAdded {
		key := &diff.ConstraintsAdded[i]
		if !strings.EqualFold(key.Type, "FOREIGN KEY") {
			continue
		}
		for _, index := range indexes {
			ref := difftypes.IndexRef{Name: index.Name, TableName: index.QualifiedTableName()}
			unique := removedUniques[constraintIdentity(ref.TableName, ref.Name, semantics)]
			if _, handled := taken[ref]; handled || replaced.Contains(ref) || (!unique && !removed.Contains(ref)) ||
				semantics.QualifiedTableIdentityKey(key.TableName) != semantics.QualifiedTableIdentityKey(ref.TableName) ||
				!startsWith(index, key.Columns, described.IndexNaming) {
				continue
			}
			key.Replaces = append(key.Replaces, ref)
			taken[ref] = struct{}{}
		}
	}
}

// Some offline catalogs represent UNIQUE constraints without a separate
// index row. Prefer an index's actual parts when the catalog supplied them.
func indexesAndRemovedUniques(database *catalog.Database, removed map[difftypes.ConstraintIdentity]bool, semantics identifier.Semantics) []catalog.Index {
	if len(removed) == 0 {
		return database.Indexes
	}
	indexes := slices.Clone(database.Indexes)
	indexed := make(map[difftypes.ConstraintIdentity]bool, len(indexes))
	for _, index := range indexes {
		indexed[constraintIdentity(index.QualifiedTableName(), index.Name, semantics)] = true
	}
	for _, key := range database.Constraints {
		identity := constraintIdentity(key.QualifiedTableName(), key.Name, semantics)
		if !indexed[identity] && removed[identity] && strings.EqualFold(key.Type, "UNIQUE") {
			indexes = append(indexes, catalog.Index{Name: key.Name, TableName: key.TableName, Schema: key.Schema,
				Columns: key.ColumnNamesOrDefault(), Parts: key.PrimaryKeyParts})
		}
	}
	return indexes
}

// tableLeaves reports whether the plan removes table.
func tableLeaves(diff *difftypes.SchemaDiff, table string, semantics identifier.Semantics) bool {
	return slices.ContainsFunc(diff.TablesRemoved.Names(), func(name string) bool {
		return semantics.QualifiedTableIdentityKey(name) == semantics.QualifiedTableIdentityKey(table)
	})
}

// addedForeignKeyUses reports whether a foreign key the plan adds starts with the
// columns of index. The server builds it on that index rather than a new one, so the
// index's drop would answer that a foreign key needs it.
func addedForeignKeyUses(diff *difftypes.SchemaDiff, index catalog.Index, semantics identifier.Semantics, naming descriptor.IndexNaming) bool {
	return slices.ContainsFunc(diff.ConstraintsAdded, func(add difftypes.ConstraintAdditionInfo) bool {
		return strings.EqualFold(add.Type, "FOREIGN KEY") &&
			semantics.QualifiedTableIdentityKey(add.TableName) == semantics.QualifiedTableIdentityKey(index.QualifiedTableName()) &&
			startsWith(index, add.Columns, naming)
	})
}

// columnsLeave reports whether the plan drops every column of index. The server
// drops an index with its last column, so a drop of the index after that answers
// that it does not exist.
func columnsLeave(diff *difftypes.SchemaDiff, index catalog.Index, semantics identifier.Semantics) bool {
	for _, table := range diff.TablesModified {
		if semantics.QualifiedTableIdentityKey(table.TableName) != semantics.QualifiedTableIdentityKey(index.QualifiedTableName()) {
			continue
		}
		return !slices.ContainsFunc(index.Columns, func(column string) bool {
			return !slices.ContainsFunc(table.ColumnsRemoved, func(removed schemamodel.Field) bool {
				return semantics.ColumnIdentityKey(removed.Name) == semantics.ColumnIdentityKey(column)
			})
		})
	}
	return false
}
