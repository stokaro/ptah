package atlasschema

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/internal/devseed"
	"ptah.run/internal/schemacompare"
)

// rehearsalPrincipals leaves an incidental SQL Server user, such as the
// login that read the target, out of the copy the dev database recreates.
// A planned reference or a dependency in the read still reaches the guard.
// The target snapshot and the statements applied to it stay intact.
func rehearsalPrincipals(current *catalog.Database, executed []string, options devseed.Options) *catalog.Database {
	if current == nil || !slices.ContainsFunc(current.Roles, func(role catalog.Role) bool { return role.DatabaseUser }) {
		return current
	}
	needed := schemacompare.ReferencedUsers(current)
	for _, role := range devseed.RolesNamed(current, executed, current.Roles, options) {
		needed[role.Name] = true
	}
	state := *current
	state.Roles = slices.DeleteFunc(slices.Clone(current.Roles), func(role catalog.Role) bool {
		return role.DatabaseUser && !needed[role.Name]
	})
	return &state
}
