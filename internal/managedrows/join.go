package managedrows

import (
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
)

// Set is every row the desired state declares for one table.
type Set struct {
	// Declaration names the table and the key columns. Where several
	// declarations name the table, it is the first of them that states a
	// schema, or else the first.
	Declaration schemamodel.ManagedData
	// Rows are the declared rows, resolved to Go values; see [Request.Rows].
	Rows []map[string]any
	// Sources name where the rows come from, one entry per declaration, for a
	// diagnostic.
	Sources []string
}

// NewSet returns the set of one declaration and its resolved rows.
func NewSet(declaration schemamodel.ManagedData, rows []map[string]any) Set {
	return Set{Declaration: declaration, Rows: rows, Sources: []string{sourceOf(declaration)}}
}

// Join returns one set per table, in the order of the first declaration of
// each, holding the rows of every set that names the table.
//
// [Compare] reads the whole table and plans a DELETE for each live row its set
// does not hold. Compared one declaration at a time, two declarations of one
// table, such as rows split over two files, would each delete the rows of the
// other.
//
// Two names are one table under names, the connection's rules, or when both
// find one table in live; see [LiveTable]. A name that states no schema is the
// table the server finds for it on the search path of names, or else one in the
// default schema. A table of that name in a schema outside the path is not the
// declared one, also when it is the only one there is yet.
//
// Declarations of one table that state different key columns are an error naming
// both sources, because a row cannot be matched on two keys. A row two of them
// declare is [Compare]'s to refuse.
func Join(sets []Set, live *catalog.Database, names identifier.Semantics) ([]Set, error) {
	joined := make([]Set, 0, len(sets))
	index := make(map[[2]string]int, len(sets))
	for _, set := range sets {
		key := tableKey(set.Declaration, live, names)
		at, seen := index[key]
		if !seen {
			index[key] = len(joined)
			set.Rows, set.Sources = slices.Clone(set.Rows), slices.Clone(set.Sources)
			joined = append(joined, set)
			continue
		}
		into := &joined[at]
		if into.Declaration.Mode != set.Declaration.Mode || into.Declaration.MaxRows != set.Declaration.MaxRows {
			return nil, fmt.Errorf("managed data for %s has conflicting modes or max_rows limits", set.Declaration.Table)
		}
		if !sameKeys(into.Declaration.Keys, set.Declaration.Keys) {
			return nil, fmt.Errorf(
				"managed data for table %s is declared with key %s in %s and with key %s in %s; "+
					"declarations of one table must have one key",
				schemamodel.QualifyTableName(set.Declaration.Schema, set.Declaration.Table),
				strings.Join(into.Declaration.Keys, ","), strings.Join(into.Sources, ", "),
				strings.Join(set.Declaration.Keys, ","), strings.Join(set.Sources, ", "))
		}
		if strings.TrimSpace(into.Declaration.Schema) == "" && strings.TrimSpace(set.Declaration.Schema) != "" {
			into.Declaration = set.Declaration
		}
		into.Rows = append(into.Rows, set.Rows...)
		into.Sources = append(into.Sources, set.Sources...)
	}
	return joined, nil
}

// tableKey identifies the table a declaration names, as its schema and its
// name under names.
func tableKey(declaration schemamodel.ManagedData, live *catalog.Database, names identifier.Semantics) [2]string {
	schema, table := declaration.Schema, declaration.Table
	if found := LiveTable(live, schema, table, names); found != nil {
		schema, table = found.Schema, found.Name
	}
	if strings.TrimSpace(schema) == "" {
		schema = names.DefaultSchema
	}
	return [2]string{names.TableIdentityKey(schema), names.TableIdentityKey(table)}
}

// sameKeys reports whether two declarations match a row on the same columns,
// in any order.
func sameKeys(left, right []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(left)), slices.Sorted(slices.Values(right)))
}

// sourceOf names where a declaration's rows come from. A published schema
// carries its rows without the file name.
func sourceOf(declaration schemamodel.ManagedData) string {
	if declaration.File != "" {
		return declaration.File
	}
	return "the published rows of " + schemamodel.QualifyTableName(declaration.Schema, declaration.Table)
}
