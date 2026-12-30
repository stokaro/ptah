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
	"ptah.run/internal/tableidentity"
)

// An owner reports an actual move. An absent parent facet alone does not
// imply detachment when the source has no partition syntax.
type partitionMove interface {
	WithParentReferences([]string) schemaext.ChangeValue
}

func catalogForPartitionMoves(db *catalog.Database, diff *difftypes.SchemaDiff, dialect string, ids identifier.Semantics) (*catalog.Database, error) {
	key := func(schema, name string) objectidentity.Key {
		return tableidentity.Subject(schema, name, dialect, ids).Key()
	}
	detached := make(map[objectidentity.Key]bool)
	var parents map[objectidentity.Key]catalog.Table
	var references map[objectidentity.Key][]string
	for _, table := range diff.TablesModified {
		for i, record := range table.FeatureChanges {
			move, ok := record.Value.(partitionMove)
			if !ok {
				continue
			}
			if parents == nil {
				parents = make(map[objectidentity.Key]catalog.Table, len(db.Tables))
				for _, observed := range db.Tables {
					parents[key(observed.Schema, observed.Name)] = observed
				}
				references = parentReferences(db, key)
			}
			child := table.Current.Table
			if schema, name, found := schemaext.ParentTableOf(child.Facets); found {
				table.FeatureChanges[i].Value = move.WithParentReferences(references[key(schema, name)])
			}
			schema, name, attached := schemaext.ParentTableOf(table.Desired.Table.Facets)
			if !attached {
				detached[key(child.Schema, child.Name)] = true
				continue
			}
			if parent, known := parents[key(schema, name)]; known {
				if err := checkAttachment(child, parent); err != nil {
					return nil, err
				}
			}
		}
	}
	if len(detached) == 0 {
		return db, nil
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
	return &result, nil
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
