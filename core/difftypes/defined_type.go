package difftypes

import "ptah.run/core/schemaext"

// DefinedTypeChange retains both definitions for a reversible migration.
// Only one name is present when a type is created or dropped.
type DefinedTypeChange struct {
	Before schemaext.SQLServerType `json:"before"`
	After  schemaext.SQLServerType `json:"after"`
}
