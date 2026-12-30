package difftypes

import "ptah.run/core/schemaext"

// DictionaryChange creates, replaces or removes a dictionary. The absent
// side of a creation or removal has an empty name.
type DictionaryChange struct {
	Before schemaext.Dictionary `json:"before"`
	After  schemaext.Dictionary `json:"after"`
}
