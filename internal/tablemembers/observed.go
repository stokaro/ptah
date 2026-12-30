package tablemembers

import (
	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/tableidentity"
)

// Observed selects read-only candidates for a table observation. A partition
// parent needs the complete hierarchy and all descendant keys, so that path
// keeps the original catalog.
func Observed(current *catalog.Database, target string, semantics identifier.Semantics) func(catalog.Table) *catalog.Database {
	key := func(schema, name string) objectidentity.Key {
		return tableidentity.Subject(schema, name, target, semantics).Key()
	}
	parents := make(map[objectidentity.Key]bool)
	for _, table := range current.Tables {
		if schema, name, found := schemaext.ParentTableOf(table.Facets); found {
			parents[key(schema, name)] = true
		}
	}
	indexes := make(map[objectidentity.Key][]int)
	constraints := make(map[objectidentity.Key][]int)
	for i, index := range current.Indexes {
		owner := key(index.Schema, index.TableName)
		indexes[owner] = append(indexes[owner], i)
	}
	for i, constraint := range current.Constraints {
		owner := key(constraint.Schema, constraint.TableName)
		constraints[owner] = append(constraints[owner], i)
	}
	return func(table catalog.Table) *catalog.Database {
		owner := key(table.Schema, table.Name)
		if parents[owner] {
			return current
		}
		view := *current
		view.Tables = nil
		view.Indexes = take(current.Indexes, indexes[owner])
		view.Constraints = take(current.Constraints, constraints[owner])
		return &view
	}
}
