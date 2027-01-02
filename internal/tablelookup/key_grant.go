package tablelookup

import (
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
)

// IsKeyGrant reports whether a grant of privilege on table is one a foreign key
// between the tables can need: it gives REFERENCES on a declared table. The server
// asks the owner of the referencing table for that privilege when it adds the key,
// as Oracle does. Whom the grant names does not matter: PUBLIC gives the privilege
// to every owner, and the owner of a table written without a schema is the connected
// account, whose name only a connection knows. A grant the keys do not need may go
// ahead of them as well, since the tables are there. scope reads the name of the
// table. A view is no table here, as it may not exist yet where a plan adds its keys.
func IsKeyGrant(tables []schemamodel.Table, privilege, table string, scope Scope) bool {
	switch strings.ToUpper(strings.TrimSpace(privilege)) {
	case "REFERENCES", "ALL", "ALL PRIVILEGES":
	default:
		return false
	}
	name := ResolveReference(tables, schemamodel.Table{}, table, scope)
	return slices.ContainsFunc(tables, func(declared schemamodel.Table) bool { return declared.QualifiedName() == name })
}
