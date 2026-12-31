package schemaexportloss

import (
	"slices"

	"ptah.run/core/schemamodel"
)

// CountTableStorage counts a table whose options are still the text of its
// source: its engine and the properties of a platform group. A source read for
// no target, or with options of another one, keeps them that way.
//
// The options of the target are facets, and their owner reports them. A table
// that has a facet is therefore left to the owners, so one table is not counted
// under two names.
func CountTableStorage(counts map[string]int, table schemamodel.Table) {
	if len(table.Facets.Kinds()) > 0 {
		return
	}
	if table.Engine != "" || statesOptions(table.Overrides) {
		counts["table options"]++
	}
}

// statesOptions reports whether a platform group holds a property other than
// the comment, which every document of a table carries on its own.
func statesOptions(groups map[string]map[string]string) bool {
	for _, group := range groups {
		for key, value := range group {
			if key != "comment" && value != "" {
				return true
			}
		}
	}
	return false
}

// CountIndexStorage counts index settings absent from DBML and inspection JSON.
func CountIndexStorage(counts map[string]int, index schemamodel.Index) {
	if len(index.IncludeColumns) > 0 {
		counts["covering columns on indexes"]++
	}
	if len(index.StorageParams) > 0 {
		counts["index storage and analyzer settings"]++
	}
	if slices.ContainsFunc(index.Parts, func(part schemamodel.IndexPart) bool { return part.Collation != "" || part.Sharding != "" }) {
		counts["collations and sharding of index keys"]++
	}
}

// CountColumnIdentity counts identity details absent from DBML and inspection JSON.
func CountColumnIdentity(counts map[string]int, field schemamodel.Field) {
	if field.IdentityStart != "" || field.IdentityIncrement != "" || field.IdentityOptions != "" {
		counts["identity sequence settings"]++
	}
	if field.IdentityGeneration != "" {
		counts["identity generation modes"]++
	}
}
