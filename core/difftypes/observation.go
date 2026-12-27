package difftypes

import (
	"cmp"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemacapture"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableidentity"
)

// TableObservationFor captures the feature namespace, the common children, the
// grants and the removal blockers of one observed table. The target dialect and identifier
// semantics must match the comparison that selected it; SQLite preserves
// whitespace in catalog names.
func TableObservationFor(current *catalog.Database, table catalog.Table, dialect string, semantics identifier.Semantics) schemacapture.TableObservation {
	result := schemacapture.TableObservation{Table: table.Clone()}
	if current == nil {
		return result
	}
	result.ColumnReadersRead = current.ColumnReadersRead
	parent := tableidentity.Subject(table.Schema, table.Name, dialect, semantics)
	result.Grants, result.GrantsDescribed = tableGrants(current, parent, dialect, semantics), current.NotDescribed.Describes(coverage.Grant)
	result.OwnedObjects = current.FeatureObjects.ForParent(parent)
	result.FeatureCoverage = current.FeatureCoverage.ForParent(parent)
	for _, index := range current.Indexes {
		if tableidentity.Subject(index.Schema, index.TableName, dialect, semantics).Key() == parent.Key() {
			result.Indexes = append(result.Indexes, index.Clone())
		}
	}
	for _, constraint := range current.Constraints {
		if tableidentity.Subject(constraint.Schema, constraint.TableName, dialect, semantics).Key() == parent.Key() {
			result.Constraints = append(result.Constraints, constraint.Clone())
		}
	}
	result.PartitionIndexes, result.PartitionConstraints = partitionReaders(current, parent, dialect, semantics)
	for _, trigger := range current.Triggers {
		if tableidentity.Subject(trigger.Schema, trigger.Table, dialect, semantics).Key() == parent.Key() {
			result.Triggers = append(result.Triggers, trigger)
		}
	}
	for _, blocker := range current.RemovalBlockers {
		if tableidentity.Subject(blocker.Schema, blocker.Table, dialect, semantics).Key() == parent.Key() {
			blocker.Columns = slices.Clone(blocker.Columns)
			result.RemovalBlockers = append(result.RemovalBlockers, blocker)
		}
	}
	for _, dependent := range current.ColumnDependents {
		if tableidentity.Subject(dependent.Schema, dependent.Table, dialect, semantics).Key() == parent.Key() {
			dependent.Columns = slices.Clone(dependent.Columns)
			result.ColumnDependents = append(result.ColumnDependents, dependent)
		}
	}
	return result
}

// partitionReaders are the indexes and the constraints of the partitions of
// table, at every level, the ones of the deepest partitions first.
func partitionReaders(current *catalog.Database, table objectidentity.ID, dialect string, semantics identifier.Semantics) ([]catalog.Index, []catalog.Constraint) {
	children := make(map[objectidentity.Key][]objectidentity.Key)
	for _, held := range current.Tables {
		if schema, name, found := schemaext.ParentTableOf(held.Facets); found {
			parent := tableidentity.Subject(schema, name, dialect, semantics).Key()
			children[parent] = append(children[parent], tableidentity.Subject(held.Schema, held.Name, dialect, semantics).Key())
		}
	}
	depths := make(map[objectidentity.Key]int)
	level := children[table.Key()]
	for depth := 1; len(level) > 0; depth++ {
		var next []objectidentity.Key
		for _, partition := range level {
			depths[partition] = depth
			next = append(next, children[partition]...)
		}
		level = next
	}
	if len(depths) == 0 {
		return nil, nil
	}
	depth := func(schema, name string) int {
		return depths[tableidentity.Subject(schema, name, dialect, semantics).Key()]
	}
	var indexes []catalog.Index
	for _, index := range current.Indexes {
		if depth(index.Schema, index.TableName) > 0 {
			indexes = append(indexes, index.Clone())
		}
	}
	var constraints []catalog.Constraint
	for _, constraint := range current.Constraints {
		if depth(constraint.Schema, constraint.TableName) > 0 {
			constraints = append(constraints, constraint.Clone())
		}
	}
	slices.SortStableFunc(indexes, func(a, b catalog.Index) int {
		return cmp.Compare(depth(b.Schema, b.TableName), depth(a.Schema, a.TableName))
	})
	slices.SortStableFunc(constraints, func(a, b catalog.Constraint) int {
		return cmp.Compare(depth(b.Schema, b.TableName), depth(a.Schema, a.TableName))
	})
	return indexes, constraints
}

// tableGrants are the rows of current's grants whose object is the table
// parent names: kind TABLE, under the same identity. A partial revoke
// subtracts from a broader grant and is not a privilege the table holds, so
// it is left out. So is a wildcard grant, whose name is a prefix rather than
// the table.
func tableGrants(current *catalog.Database, parent objectidentity.ID, dialect string, semantics identifier.Semantics) []catalog.Grant {
	var grants []catalog.Grant
	for _, grant := range current.Grants {
		if !strings.EqualFold(grant.ObjectType, "TABLE") || grant.IsPartialRevoke || grant.Wildcard ||
			tableidentity.Subject(grant.Schema, grant.ObjectName, dialect, semantics).Key() != parent.Key() {
			continue
		}
		grants = append(grants, grant)
	}
	return grants
}
