package sqlservername

import (
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/tableref"
)

// Identity pairs schema-scoped SQL Server objects under the connection's
// default schema and catalog collation. A case-sensitive catalog can hold
// Items and items side by side.
func Identity(semantics identifier.Semantics, schema, name string) string {
	return semantics.QualifiedTableIdentityKey(tableref.Canonical(schema, name))
}
