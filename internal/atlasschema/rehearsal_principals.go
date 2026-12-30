package atlasschema

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/devseed"
)

// rehearsalPrincipals leaves an incidental SQL Server user, such as the
// login that read the target, out of the copy the dev database recreates.
// A planned reference or a dependency in the read still reaches the guard.
// The target snapshot and the statements applied to it stay intact.
func rehearsalPrincipals(current *catalog.Database, executed []string, options devseed.Options) *catalog.Database {
	if current == nil || !slices.ContainsFunc(current.Roles, func(role catalog.Role) bool { return role.DatabaseUser }) {
		return current
	}
	needed := referencedUsers(current)
	for _, role := range devseed.RolesNamed(current, executed, current.Roles, options) {
		needed[role.Name] = true
	}
	state := *current
	state.Roles = slices.DeleteFunc(slices.Clone(current.Roles), func(role catalog.Role) bool {
		return role.DatabaseUser && !needed[role.Name]
	})
	return &state
}

// The user a live SQL Server source URL connects as is how a schema is
// reached. Comparing two such schemas must not copy a login into the target
// just because different logins reach them. Inspection and declarations in
// files keep all users, as does a comparison of complete databases.
func withoutSourceLogin(source atlassource.State) atlassource.State {
	if source.Kind != atlassource.KindDatabase || source.DB.ConnectedRole == "" {
		return source
	}
	name := source.DB.ConnectedRole
	connected := func(role schemamodel.Role) bool { return role.DatabaseUser && role.Name == name }
	if !slices.ContainsFunc(source.Schema.Roles, connected) || referencedUsers(source.DB)[name] {
		return source
	}
	described := *source.Schema
	described.Roles = slices.DeleteFunc(slices.Clone(source.Schema.Roles), connected)
	source.Schema = &described
	return source
}

func referencedUsers(current *catalog.Database) map[string]bool {
	needed := make(map[string]bool)
	for _, edge := range current.RoleMemberships {
		needed[edge.Role], needed[edge.Member] = true, true
	}
	for _, grant := range current.Grants {
		needed[grant.Role], needed[grant.GrantedBy], needed[grant.ObjectOwner] = true, true, true
	}
	for _, obj := range current.ObjectOwners {
		needed[obj.Owner] = true
	}
	return needed
}
