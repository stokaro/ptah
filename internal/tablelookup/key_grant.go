package tablelookup

import (
	"slices"
	"strings"

	"ptah.run/core/schemamodel"
)

// IsKeyGrant reports whether a grant of privilege on table to role is one a
// foreign key between the tables can need: it gives REFERENCES on a declared
// table to the owner of another one, whose schema has its name, as on Oracle.
// The server asks the owner of the referencing table for that privilege when it
// adds the key. scope reads the name of the table. A view is no table here, as
// it may not exist yet where a plan adds its keys.
func IsKeyGrant(tables []schemamodel.Table, role, privilege, table string, scope Scope) bool {
	switch strings.ToUpper(strings.TrimSpace(privilege)) {
	case "REFERENCES", "ALL", "ALL PRIVILEGES":
	default:
		return false
	}
	if !slices.ContainsFunc(tables, func(declared schemamodel.Table) bool {
		return strings.EqualFold(declared.Schema, strings.TrimSpace(role))
	}) {
		return false
	}
	name := ResolveReference(tables, schemamodel.Table{}, table, scope)
	return slices.ContainsFunc(tables, func(declared schemamodel.Table) bool { return declared.QualifiedName() == name })
}
