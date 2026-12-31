package schemacompare

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemastate"
)

// The user a live SQL Server source URL connects as is how a schema is
// reached. Comparing two such schemas must not copy a login into the target
// just because different logins reach them. Inspection and declarations in
// files keep all users, as does a comparison of complete databases.
func withoutSourceLogin(source schemastate.State) schemastate.State {
	if source.Kind != schemastate.KindDatabase || source.DB.ConnectedRole == "" {
		return source
	}
	name := source.DB.ConnectedRole
	connected := func(role schemamodel.Role) bool { return role.DatabaseUser && role.Name == name }
	if !slices.ContainsFunc(source.Schema.Roles, connected) || ReferencedUsers(source.DB)[name] {
		return source
	}
	described := *source.Schema
	described.Roles = slices.DeleteFunc(slices.Clone(source.Schema.Roles), connected)
	source.Schema = &described
	return source
}

// ReferencedUsers collects principals that a membership or grant still needs.
func ReferencedUsers(current *catalog.Database) map[string]bool {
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
