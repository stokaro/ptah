// Package publicgrantee refuses a declared grant to PUBLIC on a target where
// PUBLIC names only a role of that name ([platform.PublicNamesARole]), before
// a comparison plans it. There no grantee stands for every account, and the
// GRANT fails once the plan runs, after the statements before it applied.
// The comparison calls [Validate] with the database it compares against, so a
// role named PUBLIC that the database holds keeps the grant valid. Role names
// compare by case there, so `public` is another role.
package publicgrantee

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
)

// public is the grantee a GRANT renders for every account elsewhere, and the
// name of the role it names here. The SQL schema parser keeps a grantee's case
// on a target where PUBLIC names a role, so `TO public` is the role public.
const public = "PUBLIC"

// Validate refuses each grant desired declares to PUBLIC on a target where
// PUBLIC names only a role, unless desired declares a role named PUBLIC or
// current holds one. The names compare exactly, as the target compares role
// names: a role named `public` is another role. It returns nil on every other
// target, and where desired is nil. A read that does not list the roles holds
// none for this purpose, so the grant is refused there too.
//
// Measured on MySQL 8.4.13: `GRANT EXECUTE ON FUNCTION f TO PUBLIC` and
// `GRANT SELECT ON t1 TO PUBLIC` fail with Error 1410 where no role is named
// PUBLIC, after the plan created the objects before them, also where a role
// named `public` exists, and succeed once `CREATE ROLE PUBLIC` made one.
func Validate(dialect string, desired *schemamodel.Database, current *catalog.Database) error {
	if !platform.PublicNamesARole(dialect) || desired == nil {
		return nil
	}
	if current != nil && slices.ContainsFunc(current.Roles, func(role catalog.Role) bool { return role.Name == public }) {
		return nil
	}
	if slices.ContainsFunc(desired.Roles, func(role schemamodel.Role) bool { return role.Name == public }) {
		return nil
	}
	var problems []error
	for _, grant := range desired.Grants {
		if grant.Role != public {
			continue
		}
		problems = append(problems, fmt.Errorf(
			"the schema grants %s on %s to %s, and %s has no PUBLIC role that every account holds: "+
				"the GRANT fails unless a role named PUBLIC, in capitals, exists; declare CREATE ROLE PUBLIC to grant to that role, "+
				"or grant to each role that needs the privilege",
			strings.Join(grant.Privileges, ", "), target(grant), grant.Role, dialect))
	}
	return errors.Join(problems...)
}

// target is the object grant names, as [schemamodel.Grant.TargetKey] spells
// it, and a routine by its kind and name alone: a target where PUBLIC names a
// role names a routine without its argument types.
func target(grant schemamodel.Grant) string {
	if routine := strings.TrimSpace(grant.OnRoutine); routine != "" {
		kind := strings.ToUpper(strings.TrimSpace(grant.RoutineKind))
		if kind == "" {
			kind = "FUNCTION"
		}
		return kind + " " + routine
	}
	return grant.TargetKey()
}
