package schemacompare

import (
	"ptah.run/catalog"
)

// DefaultSchemaOf is the schema an object a read over info leaves
// unqualified is in: the connected schema, or in realm scope the dialect's
// default.
func DefaultSchemaOf(info catalog.ServerInfo) string {
	if info.Schema != "" {
		return info.Schema
	}
	return dialectDefaultSchema(info.Dialect)
}
