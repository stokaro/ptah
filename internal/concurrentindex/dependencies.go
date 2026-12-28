package concurrentindex

import (
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
)

// BuildSource identifies who requested concurrent creation.
type BuildSource uint8

const (
	// Automatic lets the planner use a transactional build.
	Automatic BuildSource = iota
	// Requested requires the operator's choice or a diagnostic.
	Requested
)

// OrderedBuilds keeps a unique index ahead of a foreign key that needs it.
// Concurrent builds run in a later file whose rollback also runs first.
func OrderedBuilds(diff *difftypes.SchemaDiff, desired *schemamodel.Database, dialect string, refs []difftypes.IndexRef, source BuildSource) ([]difftypes.IndexRef, error) {
	if len(refs) == 0 {
		return refs, nil
	}
	key := diff.EffectiveIdentifierSemantics(dialect).QualifiedTableIdentityKey
	targets := make(map[string][][]string)
	for _, constraint := range diff.ConstraintsAdded {
		if constraint.ForeignTable != "" {
			name := key(constraint.ForeignTable)
			targets[name] = append(targets[name], referencedColumns(constraint.ForeignColumns, constraint.ForeignColumn))
		}
	}
	// A new table can carry its own foreign keys outside ConstraintsAdded.
	added := make(map[string]bool)
	for _, table := range diff.TablesAdded {
		added[key(table.Name)] = true
	}
	for _, fk := range difftypes.ForeignKeyDeclarationsOf(desired) {
		if added[key(fk.TableName)] {
			name := key(fk.ForeignTable)
			targets[name] = append(targets[name], referencedColumns(fk.ForeignColumns, fk.ForeignColumn))
		}
	}
	if len(targets) == 0 {
		return refs, nil
	}
	dependent := make(map[difftypes.IndexRef]bool)
	for _, change := range diff.IndexesAdded {
		index := change.Index
		if !index.Unique || index.Condition != "" {
			continue
		}
		for _, columns := range targets[key(change.TableName)] {
			if coversReference(index, columns) {
				dependent[difftypes.IndexRef{Name: index.Name, TableName: change.TableName}] = true
			}
		}
	}
	var selected []difftypes.IndexRef
	for _, ref := range refs {
		if !dependent[ref] {
			selected = append(selected, ref)
			continue
		}
		if source == Requested {
			return nil, fmt.Errorf("cannot build unique index %q on %q concurrently: a foreign key in the transactional migration needs the index first; build the index in a separate migration", ref.Name, ref.TableName)
		}
	}
	return selected, nil
}

func referencedColumns(columns []string, column string) []string {
	if len(columns) == 0 && column != "" {
		return []string{column}
	}
	return columns
}

func coversReference(index schemamodel.Index, columns []string) bool {
	fields := index.Fields
	if len(index.Parts) > 0 {
		fields = make([]string, 0, len(index.Parts))
		for _, part := range index.Parts {
			fields = append(fields, part.Name)
		}
	}
	if len(fields) != len(columns) || len(columns) == 0 {
		return false
	}
	for _, column := range columns {
		if !slices.Contains(fields, column) {
			return false
		}
	}
	return true
}

// removedIndexOwners detects indexes that disappear with their table or a
// column. Dropping them in the concurrent file would run after the owner
// disappeared. Its rollback would try to create them before the owner exists.
func removedIndexOwners(diff *difftypes.SchemaDiff, current *catalog.Database, dialect string) func(difftypes.IndexRef) bool {
	key := diff.EffectiveIdentifierSemantics(dialect).QualifiedTableIdentityKey
	tables := make(map[string]bool)
	for _, table := range diff.TablesRemoved {
		tables[key(table.Name)] = true
	}
	columns := make(map[string][]string)
	for _, table := range diff.TablesModified {
		if len(table.ColumnsRemoved) > 0 {
			columns[key(table.TableName)] = table.ColumnsRemoved.Names()
		}
	}
	indexes := make(map[difftypes.IndexRef]catalog.Index)
	if current != nil && len(columns) > 0 {
		for _, index := range current.Indexes {
			name := key(index.QualifiedTableName())
			if len(columns[name]) > 0 {
				indexes[difftypes.IndexRef{TableName: name, Name: index.Name}] = index
			}
		}
	}
	return func(ref difftypes.IndexRef) bool {
		ref.TableName = key(ref.TableName)
		if tables[ref.TableName] {
			return true
		}
		removed := columns[ref.TableName]
		if len(removed) == 0 {
			return false
		}
		idx, known := indexes[ref]
		// Expressions and predicates may read a removed column outside the
		// list of key columns. Keep uncertain dependencies in plan order.
		if !known || idx.Condition != "" || idx.KeyPartsIncomplete {
			return true
		}
		for _, part := range idx.Parts {
			if part.Expr != "" || slices.Contains(removed, part.Name) {
				return true
			}
		}
		for _, column := range removed {
			if slices.Contains(idx.Columns, column) || slices.Contains(idx.IncludeColumns, column) {
				return true
			}
		}
		return false
	}
}
