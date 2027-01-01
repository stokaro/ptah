package compare

import (
	"fmt"
	"sort"
	"strconv"

	"ptah.run/catalog"
	"ptah.run/core/coverage"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
)

// Roles performs PostgreSQL role comparison between generated and database schemas.
//
// This function handles the comparison of PostgreSQL database roles, which are
// used for authentication, authorization, and access control. Roles are compared
// by name and their complete attribute definition.
//
// # Role Comparison Logic
//
// **Generated Schema Roles**:
//   - Includes all roles defined in Go struct annotations
//   - These are roles the developer intentionally created for application security
//
// **Database Schema Roles**:
//   - Includes all user-defined roles the reader found, described or not
//   - Excludes system roles (pg_*, postgres) for safety
//
// # Described Is Not The Same Question As Present
//
// PostgreSQL roles belong to the cluster, not to one database, so a reader
// asked to describe one schema leaves out roles that schema does not use even
// though they exist on the server (stokaro/ptah#1267). Existence is a
// different question from description, and answering it from the description
// alone reads "out of scope" as "absent": the diff plans CREATE ROLE for a
// role that is already there and the server refuses it at SQLSTATE 42710.
//
// So a role counts as present when it appears in either Database.Roles or
// Database.RolesOutOfScope, which together are every role the reader manages.
// Nothing else about this comparison changes: a role that exists is still
// compared attribute by attribute wherever the reader found it, so an
// ALTER ROLE the annotations ask for is still planned for a role outside the
// described scope. See stokaro/ptah#1276 for the general shape of this
// defect.
//
// The union is not every role the server has, and this comparison must not be
// described as if it were. A PostgreSQL reader excludes the reserved pg_ roles
// and the bootstrap superuser from both lists, because Ptah manages neither in
// either direction, so a reserved name reaching this function would land in
// RolesAdded and be planned as a statement the server refuses -- measured on
// PostgreSQL 17.10, `role "postgres"` gave `CREATE ROLE "postgres" ...` and
// SQLSTATE 42710, and `role "pg_monitor"` gave SQLSTATE 42939.
//
// A reserved name therefore never reaches this function: the desired schema is
// refused first, at the surfaces that accept one and can return an error
// (stokaro/ptah#1312). This comparison keeps no opinion about reserved names,
// which is why it still needs no error return. The single definition of
// "reserved" lives in [ptah.run/internal/pgreservedrole], shared with the
// reader's own exclusion so the two cannot disagree.
//
// # Role Modification Detection
//
// Roles are considered modified if any of the following differ:
//   - Login capability (can the role login)
//   - Password, only where the declaration has one and the server reports
//     that the role has none; a changed password is not detected
//   - Superuser status (administrative privileges)
//   - CreateDB capability (can create databases)
//   - CreateRole capability (can create other roles)
//   - Inherit capability (inherits privileges from granted roles)
//   - Replication capability (can initiate replication)
//
// # Example Scenarios
//
// **Role addition**:
//   - Generated schema defines "app_user" role
//   - Database doesn't have this role
//   - Result: "app_user" added to diff.RolesAdded
//
// **Role removal**:
//   - Roles are NOT automatically marked for removal for safety reasons
//   - Existing roles not defined in schema are left untouched
//   - Manual role removal should be done by DBAs when needed
//
// **Role modification**:
//   - Both have "api_user" role
//   - Generated: different login capability or privileges
//   - Result: RoleDiff added to diff.RolesModified
//
// # Parameters
//
//   - generated: Target schema parsed from Go struct annotations
//   - database: Current database schema from database introspection
//   - diff: SchemaDiff structure to populate with discovered differences
//
// # Side Effects
//
// Modifies the provided diff parameter by populating:
//   - diff.RolesAdded: Roles that need to be created
//   - diff.RolesRemoved: Always empty (roles are not automatically removed for safety)
//   - diff.RolesModified: Roles with attribute differences
//
// # Output Consistency
//
// Results are sorted alphabetically for consistent output across multiple runs.
func Roles(
	desired *schemamodel.Database,
	database *catalog.Database,
	diff *difftypes.SchemaDiff,
	semantics identifier.Semantics,
	cov Coverage,
) {
	// Build lookup maps for role comparison, keyed by the name the target
	// stores each role under; see [roleKey].
	generatedRoleMap := make(map[string]schemamodel.Role)
	for _, role := range desired.Roles {
		generatedRoleMap[roleKey(role.Name, semantics)] = role
	}

	databaseRoleMap := managedRoles(database, semantics)

	// Find added roles
	for roleName := range generatedRoleMap {
		if _, exists := databaseRoleMap[roleName]; !exists {
			diff.RolesAdded = append(diff.RolesAdded, generatedRoleMap[roleName])
		}
	}

	// Note: We intentionally do not automatically mark roles for removal.
	// Roles are security-sensitive objects that may be created by DBAs,
	// other applications, or infrastructure setup. Automatic removal could
	// be dangerous and break authentication/authorization.
	// If role removal is needed, it should be done explicitly by the DBA.

	// Detect role attribute modifications. A role whose attributes the reader
	// did not read exists and is matched, and nothing says its attributes
	// differ: comparing their zero values would plan an ALTER for every
	// attribute the desired role sets.
	for roleName, generatedRole := range generatedRoleMap {
		if databaseRole, roleExists := databaseRoleMap[roleName]; roleExists {
			diff.Matched.Roles++
			if databaseRole.AttributesUnknown {
				continue
			}
			roleComparison := RoleDefinitions(generatedRole, databaseRole)
			if len(roleComparison.Changes) > 0 {
				diff.RolesModified = append(diff.RolesModified, roleComparison)
			}
		}
	}

	// PostgreSQL roles are cluster-scoped, so a reader restricted to one
	// database or one schema describes a subset of them by construction. A role
	// such a read did not report is unknown, not missing, and planning
	// CREATE ROLE for it fails the migration with `role "..." already exists`
	// (stokaro/ptah#1267, stokaro/ptah#1276).
	//
	// `CREATE ROLE` has no conditional form on any dialect Ptah renders, so a
	// withheld role is recorded as undecided instead of vanishing.
	kept, withheld := keepPlannedAdditions(cov,
		coverage.Role, diff.RolesAdded, roleSpelling, roleDisplay, unguardedCreations(),
	)
	diff.RolesAdded = kept
	cov.recordUndecidedAdditions(withheld)

	// Ensure consistent ordering of results
	sort.Slice(diff.RolesAdded, func(i, j int) bool { return diff.RolesAdded[i].Name < diff.RolesAdded[j].Name })
	sort.Slice(diff.RolesRemoved, func(i, j int) bool { return diff.RolesRemoved[i].Name < diff.RolesRemoved[j].Name })
	sort.Slice(diff.RolesModified, func(i, j int) bool {
		return diff.RolesModified[i].RoleName < diff.RolesModified[j].RoleName
	})
}

// managedRoles is every role the reader manages, keyed by name, whether or
// not it described the role. A role missing from here is a role this reader
// would not report at all -- one that does not exist, or one Ptah never
// manages; a role missing from database.Roles alone is only a role this
// description does not speak about.
//
// The described entry wins when a name is in both lists. A PostgreSQL
// reader's two lists are disjoint by construction, so this decides nothing
// there; it decides for every other producer of a Database -- a
// hand-assembled one, a merged one, a future reader whose scoping rule
// overlaps -- and without it the later list would silently overwrite the
// attributes the description was read from.
func managedRoles(database *catalog.Database, semantics identifier.Semantics) map[string]catalog.Role {
	roles := make(map[string]catalog.Role, len(database.Roles)+len(database.RolesOutOfScope))
	for _, role := range database.Roles {
		roles[roleKey(role.Name, semantics)] = role
	}
	for _, role := range database.RolesOutOfScope {
		key := roleKey(role.Name, semantics)
		if _, described := roles[key]; described {
			continue
		}
		roles[key] = role
	}
	return roles
}

// roleKey is the name a role is matched by: the name the target stores it
// under, which both sides of a comparison agree on. On Oracle an unquoted
// reader is stored as READER, so a declared reader is the role READER the
// catalog reports. Compared as written, the role is planned as a CREATE ROLE
// on every run after the first, which Oracle refuses with ORA-01921, and every
// grant to it is planned again. A quoted "reader" is stored as reader and
// stays a different role.
//
// A server that compares names under its catalog collation answers for a
// role name too, and a name it answered for is keyed by the class it put the
// name in, as a table name is: measured on SQL Server 2025, the roles App and
// APP are one role under a case-insensitive collation and two under a
// case-sensitive one (stokaro/ptah#6741).
func roleKey(name string, semantics identifier.Semantics) string {
	if semantics.TableNames == identifier.ComparisonCatalogResolved && semantics.Resolves(name) {
		return semantics.TableIdentityKey(name)
	}
	return semantics.StoredName(name)
}

// RoleDefinitions compares individual role definitions and returns detailed differences.
//
// This function performs attribute-by-attribute comparison of PostgreSQL role definitions,
// identifying specific changes needed to bring the database role in line with the target
// role definition. It handles all PostgreSQL role attributes including privileges and capabilities.
//
// # Comparison Attributes
//
// The function compares the following role attributes:
//   - **Login**: Whether the role can login to the database
//   - **Password**: Role password (note: actual passwords are not compared for security)
//   - **Superuser**: Whether the role has superuser privileges
//   - **CreateDB**: Whether the role can create databases
//   - **CreateRole**: Whether the role can create other roles
//   - **Inherit**: Whether the role inherits privileges from granted roles
//   - **Replication**: Whether the role can initiate streaming replication
//
// # Password Handling
//
// Password comparison is handled specially:
//   - If target role has a password and the database reports it absent, it's marked as changed
//   - If target role has no password and the database reports one present, no change is recorded
//   - If password presence is unknown, no change is inferred
//   - Actual password values are not compared for security reasons
//
// # Change Format
//
// Changes are recorded in "old_value -> new_value" format for clarity:
//   - Boolean attributes: "false -> true" or "true -> false"
//   - Password: "password_update_required", which names no value
//
// # Parameters
//
//   - generated: Target role definition from Go struct annotations
//   - database: Current role definition from database introspection
//
// # Return Value
//
// Returns a RoleDiff structure containing:
//   - RoleName: Name of the role being compared
//   - Changes: Map of attribute changes in "old -> new" format
//
// # Example Output
//
//	RoleDiff{
//		RoleName: "app_user",
//		Changes: map[string]string{
//			"login": "false -> true",
//			"createdb": "false -> true",
//			"password": "password_update_required",
//		},
//	}
func RoleDefinitions(desired schemamodel.Role, database catalog.Role) difftypes.RoleDiff {
	roleDiff := difftypes.RoleDiff{
		RoleName: desired.Name,
		Changes:  make(map[string]string),
		Desired:  desired,
	}

	// Compare login capability
	if desired.DatabaseUser != database.DatabaseUser {
		roleDiff.Changes["database_user"] = fmt.Sprintf("%t -> %t", database.DatabaseUser, desired.DatabaseUser)
	}
	if desired.LoginName != database.LoginName {
		roleDiff.Changes["login_name"] = difftypes.ChangeText(strconv.Quote(database.LoginName), strconv.Quote(desired.LoginName))
	}
	if desired.Login != database.Login {
		roleDiff.Changes["login"] = fmt.Sprintf("%t -> %t", database.Login, desired.Login)
	}

	// Compare password (special handling for security)
	// We only detect if a password needs to be set, not compare actual values
	if desired.Password != "" && database.PasswordState == catalog.RolePasswordAbsent {
		// If target has password but database role doesn't, mark for update
		roleDiff.Changes["password"] = "password_update_required"
	}

	// Compare superuser status
	if desired.Superuser != database.Superuser {
		roleDiff.Changes["superuser"] = fmt.Sprintf("%t -> %t", database.Superuser, desired.Superuser)
	}

	// Compare createdb capability
	if desired.CreateDB != database.CreateDB {
		roleDiff.Changes["createdb"] = fmt.Sprintf("%t -> %t", database.CreateDB, desired.CreateDB)
	}

	// Compare createrole capability
	if desired.CreateRole != database.CreateRole {
		roleDiff.Changes["createrole"] = fmt.Sprintf("%t -> %t", database.CreateRole, desired.CreateRole)
	}

	// Compare inherit capability
	if desired.Inherit != database.Inherit {
		roleDiff.Changes["inherit"] = fmt.Sprintf("%t -> %t", database.Inherit, desired.Inherit)
	}

	compareRoleAccess(desired, database, roleDiff.Changes)
	if desired.Replication != database.Replication {
		roleDiff.Changes["replication"] = fmt.Sprintf("%t -> %t", database.Replication, desired.Replication)
	}

	// Compare the kind: on YDB a user and a group are two kinds of principal,
	// and no statement turns one into the other. Every other reader reports
	// false, and a declared group is refused before a comparison there.
	if desired.Group != database.Group {
		roleDiff.Changes["group"] = fmt.Sprintf("%t -> %t", database.Group, desired.Group)
	}

	return roleDiff
}

// A declaration can manage one PostgreSQL access option and leave the
// remaining server values alone.
func compareRoleAccess(desired schemamodel.Role, database catalog.Role, changes map[string]string) {
	if (desired.BypassRLS || desired.BypassRLSStated) && desired.BypassRLS != database.BypassRLS {
		changes["bypass_rls"] = fmt.Sprintf("%t -> %t", database.BypassRLS, desired.BypassRLS)
	}
	if desired.ConnectionLimit != nil {
		before := int64(-1)
		if database.ConnectionLimit != nil {
			before = *database.ConnectionLimit
		}
		if before != *desired.ConnectionLimit {
			changes["conn_limit"] = fmt.Sprintf("%d -> %d", before, *desired.ConnectionLimit)
		}
	}
	if desired.ValidUntil != "" {
		before := database.ValidUntil
		if before == "" {
			before = "infinity"
		}
		if desired.ValidUntil != before {
			changes["valid_until"] = difftypes.ChangeText(before, desired.ValidUntil)
		}
	}
}

// roleSpelling is globalName for a change that carries its operand. A role is
// not owned by a schema, so it has none to name.
func roleSpelling(role schemamodel.Role) (schema string, spellings []string) {
	return globalName(role.Name)
}

// roleDisplay names one for a record a person reads.
func roleDisplay(role schemamodel.Role) string { return role.Name }
