package postgres

import (
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
)

// restoreEnumAccess gives each enum the plan created again the privileges and
// the owner of the old type. CREATE TYPE gives the type to the role that runs
// it, and lets every role use it, besides those the default privileges of that
// role name.
//
// It runs behind every statement that uses the new type, because the role may
// lose its rights with it. The change of owner comes last: PostgreSQL moves the
// privileges the role granted to the new owner.
func restoreEnumAccess(result []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []ast.Node {
	for _, enumDiff := range diff.EnumsModified {
		if _, rebuilt := enumRebuild(diff.DeclaredUserTypes, enumDiff, semantics); !rebuilt || enumDiff.Access == nil {
			continue
		}
		access, enum := *enumDiff.Access, quotePostgresIdentifierPath(enumDiff.EnumName)
		if !access.Unlisted {
			result = append(result, enumUsage(access, enum, creationPrivileges(diff, "TYPE", enumDiff.EnumName, semantics), diff.ConnectedRole)...)
		}
		if access.Owner != "" && diff.ConnectedRole != "" && access.Owner != diff.ConnectedRole {
			result = append(result, ast.NewRawSQL(fmt.Sprintf("ALTER TYPE %s OWNER TO %s", enum, quotePostgresIdentifier(access.Owner))))
		}
	}
	return result
}

// enumUsage takes from a new type the USAGE the old one did not give, and gives
// what is missing. created is what the default privileges of creator change on
// a type it creates.
func enumUsage(access catalog.TypeAccess, enum string, created []catalog.CreationPrivilege, creator string) []ast.Node {
	everybody := !access.Changed || slices.ContainsFunc(access.Usage, func(grant catalog.TypeGrant) bool { return grant.Grantee == "" })
	var nodes []ast.Node
	revoke := func(what, role string) {
		nodes = append(nodes, ast.NewRawSQL(fmt.Sprintf("REVOKE %s ON TYPE %s FROM %s", what, enum, role)))
	}
	if !everybody {
		revoke("USAGE", "PUBLIC")
	}
	for _, given := range created {
		if given.Withheld || given.Role == "PUBLIC" || given.Role == creator || given.Role == access.Owner {
			continue
		}
		at := slices.IndexFunc(access.Usage, func(grant catalog.TypeGrant) bool { return grant.Grantee == given.Role })
		switch {
		case at < 0:
			revoke("USAGE", quotePostgresIdentifier(given.Role))
		case given.WithOption && !access.Usage[at].Grantable:
			revoke("GRANT OPTION FOR USAGE", quotePostgresIdentifier(given.Role))
		}
	}
	withheld := slices.ContainsFunc(created, func(given catalog.CreationPrivilege) bool { return given.Withheld && given.Role == "PUBLIC" })
	if everybody && withheld {
		nodes = append(nodes, ast.NewRawSQL(fmt.Sprintf("GRANT USAGE ON TYPE %s TO PUBLIC", enum)))
	}
	for _, grant := range access.Usage {
		if grant.Grantee == "" {
			continue
		}
		statement := fmt.Sprintf("GRANT USAGE ON TYPE %s TO %s", enum, quotePostgresIdentifier(grant.Grantee))
		if grant.Grantable {
			statement += " WITH GRANT OPTION"
		}
		nodes = append(nodes, ast.NewRawSQL(statement))
	}
	return nodes
}
