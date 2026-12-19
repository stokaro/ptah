package compare

import (
	"slices"

	"ptah.run/catalog"
	"ptah.run/internal/objectowner"
)

// CurrentSuperuser says whether each role database describes is a superuser,
// keyed by the name the server stores, for
// [difftypes.SchemaDiff.CurrentSuperuser]. A role whose attributes the read
// did not establish has no entry, and neither has a role the read does not
// name. A role an exclude selector took out of the description keeps its
// entry: the selector leaves the role unmanaged, and a plan that gives a
// publication back to it still needs to know what the role is.
//
// Only a target that manages the owner of a publication ([objectowner.Manages])
// has a plan that reads it, so every other target's map stays nil, as it does
// for a read that describes no role.
func CurrentSuperuser(database *catalog.Database, target string) map[string]bool {
	if database == nil || !objectowner.Manages(target, objectowner.Publication) {
		return nil
	}
	var superuser map[string]bool
	for _, role := range slices.Concat(database.Roles, database.RolesOutOfScope) {
		if role.AttributesUnknown {
			continue
		}
		if superuser == nil {
			superuser = make(map[string]bool)
		}
		superuser[role.Name] = role.Superuser
	}
	return superuser
}
