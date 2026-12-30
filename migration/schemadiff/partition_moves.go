package schemadiff

import (
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/tableidentity"
	"ptah.run/migration/schemadiff/internal/compare"
)

// An owner reports an actual move. An absent parent facet alone does not
// imply detachment when the source has no partition syntax.
type partitionMove interface {
	WithParentReferences([]string) schemaext.ChangeValue
}

func catalogForPartitionMoves(db *catalog.Database, desired *schemamodel.Database, diff *difftypes.SchemaDiff,
	dialect string, ids identifier.Semantics) (*catalog.Database, error) {
	key := func(schema, name string) objectidentity.Key {
		return tableidentity.Subject(schema, name, dialect, ids).Key()
	}
	if !hasPartitionMove(diff) {
		return db, nil
	}
	detached := make(map[objectidentity.Key]bool)
	parents := make(map[objectidentity.Key]catalog.Table, len(db.Tables))
	for _, observed := range db.Tables {
		parents[key(observed.Schema, observed.Name)] = observed
	}
	projected := changedLayouts(diff, key)
	references := parentReferences(db, key)
	for _, table := range diff.TablesModified {
		for i, record := range table.FeatureChanges {
			move, ok := record.Value.(partitionMove)
			if !ok {
				continue
			}
			child := table.Current.Table
			oldSchema, oldName, member := schemaext.ParentTableOf(child.Facets)
			if member {
				table.FeatureChanges[i].Value = move.WithParentReferences(references[key(oldSchema, oldName)])
			}
			schema, name, attached := schemaext.ParentTableOf(table.Desired.Table.Facets)
			if !attached {
				detached[key(child.Schema, child.Name)] = true
				continue
			}
			target := key(schema, name)
			var err error
			if layout, changed := projected[target]; changed {
				err = checkPlannedAttachment(child, layout, desired, dialect, ids)
			} else if parent, known := parents[target]; known {
				err = checkAttachment(child, parent)
			}
			if err != nil {
				return nil, err
			}
		}
	}
	return releasedPartitionCopies(db, detached, key), nil
}

func hasPartitionMove(diff *difftypes.SchemaDiff) bool {
	for _, table := range diff.TablesModified {
		for _, record := range table.FeatureChanges {
			if _, ok := record.Value.(partitionMove); ok {
				return true
			}
		}
	}
	return false
}

func releasedPartitionCopies(db *catalog.Database, detached map[objectidentity.Key]bool,
	key func(string, string) objectidentity.Key) *catalog.Database {
	if len(detached) == 0 {
		return db
	}

	// DETACH runs before the table changes. Its copies are ordinary
	// constraints and indexes by the time those changes run. Keep the
	// original observation intact for reversal and for the caller.
	result := *db
	result.Indexes = slices.Clone(db.Indexes)
	for i, index := range result.Indexes {
		if index.PartitionAttached && detached[key(index.Schema, index.TableName)] {
			result.Indexes[i].PartitionAttached = false
		}
	}
	result.Constraints = slices.Clone(db.Constraints)
	for i, constraint := range result.Constraints {
		if constraint.Inherited && detached[key(constraint.Schema, constraint.TableName)] {
			result.Constraints[i].Inherited = false
		}
	}
	return &result
}

func parentReferences(db *catalog.Database, key func(string, string) objectidentity.Key) map[objectidentity.Key][]string {
	keys := make(map[objectidentity.Key][]string)
	for _, fk := range db.Constraints {
		if fk.Type != "FOREIGN KEY" || fk.ForeignTable == nil || fk.Inherited {
			continue
		}
		parent := key(fk.ForeignSchema, *fk.ForeignTable)
		keys[parent] = append(keys[parent], fmt.Sprintf("%q on %q", fk.Name, catalog.QualifyTableName(fk.Schema, fk.TableName)))
	}
	for parent, names := range keys {
		slices.Sort(names)
		keys[parent] = slices.Compact(names)
	}
	return keys
}

// Both sides come from the same catalog, so RawType includes the same
// server spelling and type modifiers. A child may enforce stricter nulls.
func checkAttachment(child, parent catalog.Table) error {
	columns := make(map[string]catalog.Column, len(child.Columns))
	for _, col := range child.Columns {
		columns[col.Name] = col
	}
	mismatch := func(column, reason string) error {
		return fmt.Errorf("%w: cannot attach partition %q to %q: column %q %s", ptaherr.ErrUnsupportedFeature,
			catalog.QualifyTableName(child.Schema, child.Name), catalog.QualifyTableName(parent.Schema, parent.Name), column, reason)
	}
	for _, col := range parent.Columns {
		held, exists := columns[col.Name]
		switch {
		case !exists:
			return mismatch(col.Name, "is missing from the partition")
		case held.RawType() != col.RawType() || held.UDTSchema != col.UDTSchema:
			return mismatch(col.Name, "has a different type from the parent")
		case col.IsNullable == "NO" && held.IsNullable == "YES":
			return mismatch(col.Name, "must be NOT NULL")
		}
		delete(columns, col.Name)
	}
	for _, col := range child.Columns {
		if _, extra := columns[col.Name]; extra {
			return mismatch(col.Name, "is missing from the parent")
		}
	}
	return nil
}

type parentLayout struct {
	table   schemamodel.Table
	dropped string
}

// ATTACH can follow a parent creation, column addition or change. Only those
// plans need to compare a declaration against the child's live layout.
func changedLayouts(diff *difftypes.SchemaDiff, key func(string, string) objectidentity.Key) map[objectidentity.Key]parentLayout {
	tables := make(map[objectidentity.Key]parentLayout)
	for _, addition := range diff.TablesAdded {
		table := addition.Table
		tables[key(table.Schema, table.Name)] = parentLayout{table: table}
	}
	for _, modification := range diff.TablesModified {
		if len(modification.ColumnsAdded)+len(modification.ColumnsRemoved)+len(modification.ColumnsModified) > 0 {
			table := modification.Desired.Table
			layout := parentLayout{table: table}
			if len(modification.ColumnsRemoved) > 0 {
				layout.dropped = modification.ColumnsRemoved[0].Name
			}
			tables[key(table.Schema, table.Name)] = layout
		}
	}
	return tables
}

func checkPlannedAttachment(child catalog.Table, planned parentLayout, desired *schemamodel.Database,
	dialect string, ids identifier.Semantics) error {
	parent := planned.table
	mismatch := func(column, reason string) error {
		return fmt.Errorf("%w: cannot attach partition %q to %q: column %q %s", ptaherr.ErrUnsupportedFeature,
			catalog.QualifyTableName(child.Schema, child.Name), parent.QualifiedName(), column, reason)
	}
	// Column drops can run after ATTACH, while a competing partition
	// can move DETACH ahead of the normal column-change window.
	if planned.dropped != "" {
		return mismatch(planned.dropped, "is being dropped from the parent, apply that change separately")
	}
	layout := compare.TableColumnsWithSemantics(parent, child, desired, dialect, ids)
	if len(layout.ColumnsAdded) > 0 {
		return mismatch(layout.ColumnsAdded[0].Name, "is missing from the partition")
	}
	if len(layout.ColumnsRemoved) > 0 {
		return mismatch(layout.ColumnsRemoved[0].Name, "is missing from the parent")
	}
	for _, col := range layout.ColumnsModified {
		if col.Changes["type"] != "" {
			return mismatch(col.ColumnName, "has a different type from the parent")
		}
		if col.Changes["nullable"] != "" && !col.Desired.Nullable {
			return mismatch(col.ColumnName, "must be NOT NULL")
		}
	}
	return nil
}
