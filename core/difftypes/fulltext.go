package difftypes

import "ptah.run/core/schemaext"

// FullTextChanges separates full-text drops from creates so a unique key
// can change between the removal of its old index and the new declaration.
type FullTextChanges struct {
	CatalogsAdded   []schemaext.FullTextCatalog `json:"catalogs_added,omitempty"`
	CatalogsRemoved []schemaext.FullTextCatalog `json:"catalogs_removed,omitempty"`
	IndexesAdded    []schemaext.FullTextIndex   `json:"indexes_added,omitempty"`
	IndexesRemoved  []schemaext.FullTextIndex   `json:"indexes_removed,omitempty"`
}
