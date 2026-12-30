package atlasfilter

import (
	"slices"

	"ptah.run/core/schemaext"
)

// The live and desired sides use the same schemaext types. Project their
// cloned slices together so the sides agree on which objects a table owns.
// In particular, a nil list of full-text indexes leaves live indexes alone.
func (s *exclusionState) excludeEngineObjects(
	catalogs *[]schemaext.FullTextCatalog, indexes *[]schemaext.FullTextIndex,
	types *[]schemaext.SQLServerType, dictionaries *[]schemaext.Dictionary,
) {
	*indexes = slices.DeleteFunc(*indexes, func(index schemaext.FullTextIndex) bool {
		// An explicit key lets SQL declare the index without its table.
		return s.tableExcluded(index.Schema, index.Table) || s.schemaExcluded(index.Schema) ||
			s.matches("table", s.nameCandidates(index.Schema, index.Table)...)
	})
	*catalogs = slices.DeleteFunc(*catalogs, func(catalog schemaext.FullTextCatalog) bool {
		return s.matches("fulltext_catalog", catalog.Name)
	})
	*types = slices.DeleteFunc(*types, func(t schemaext.SQLServerType) bool {
		return s.matches("type", s.nameCandidates(t.Schema, t.Name)...) || s.schemaExcluded(t.Schema)
	})
	*dictionaries = slices.DeleteFunc(*dictionaries, func(d schemaext.Dictionary) bool {
		return s.matches("dictionary", s.nameCandidates(d.Schema, d.Name)...) || s.schemaExcluded(d.Schema)
	})
}

func (s *scopeSelection) selectEngineObjects(
	tables map[tableIdentity]struct{}, referenced map[string]struct{},
	catalogs *[]schemaext.FullTextCatalog, indexes *[]schemaext.FullTextIndex,
	types *[]schemaext.SQLServerType, dictionaries *[]schemaext.Dictionary,
) {
	*indexes = slices.DeleteFunc(*indexes, func(i schemaext.FullTextIndex) bool {
		return !s.tableKept(tables, i.Schema, i.Table) && !s.selected(typeList("table"), i.Schema, i.Table)
	})
	*catalogs = slices.DeleteFunc(*catalogs, func(c schemaext.FullTextCatalog) bool {
		if s.selectedNames(typeList("fulltext_catalog"), c.Name) {
			return false
		}
		return !slices.ContainsFunc(*indexes, func(i schemaext.FullTextIndex) bool {
			return i.Catalog == c.Name || i.Catalog == "" && c.Default
		})
	})
	*types = slices.DeleteFunc(*types, func(t schemaext.SQLServerType) bool {
		return !s.selected(typeList("type"), t.Schema, t.Name) && !typeNameReferenced(referenced, t.Schema, t.Name)
	})
	*dictionaries = slices.DeleteFunc(*dictionaries, func(d schemaext.Dictionary) bool {
		return !s.selected(typeList("dictionary"), d.Schema, d.Name)
	})
}
