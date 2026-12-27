package postgres

import (
	"fmt"
	"slices"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/pgtypeaccess"
)

// restoreEnumAccess gives each enum the plan created again the privileges and
// the owner of the old type. CREATE TYPE gives the type to the role that runs
// it, and lets every role use it, besides those the default privileges of that
// role name.
//
// It runs behind every statement that uses the new type, because the role may
// lose its rights with it. The change of owner comes last: PostgreSQL moves the
// privileges the role granted to the new owner.
//
// What names a role goes into a block that asks the server for the role first;
// see [pgtypeaccess]. What names none is a statement of its own, so nothing the
// server lacks keeps a type open that was closed. CockroachDB runs no such
// statement in a block, so there the owner alone is a statement as well.
func restoreEnumAccess(result []ast.Node, diff *difftypes.SchemaDiff, semantics identifier.Semantics) []ast.Node {
	for _, enumDiff := range diff.EnumsModified {
		if _, rebuilt := enumRebuild(diff.DeclaredUserTypes, enumDiff, semantics); !rebuilt || enumDiff.Access == nil {
			continue
		}
		access, enum := *enumDiff.Access, quotePostgresIdentifierPath(enumDiff.EnumName)
		var steps []pgtypeaccess.Step
		if !access.Unlisted {
			var open []ast.Node
			open, steps = enumUsage(access, enum, creationPrivileges(diff, "TYPE", enumDiff.EnumName, semantics), diff.ConnectedRole)
			result = append(result, open...)
		}
		if access.Owner != "" && diff.ConnectedRole != "" && access.Owner != diff.ConnectedRole {
			if access.OwnerWithheld {
				result = append(result, ast.NewComment("WARNING: "+pgtypeaccess.NotGivenBack("enum "+enumDiff.EnumName, access.Owner)))
			} else {
				steps = append(steps, pgtypeaccess.Step{Action: pgtypeaccess.SetOwner, Role: access.Owner})
			}
		}
		switch {
		case len(steps) == 0:
		case access.Unlisted:
			result = append(result, ast.NewRawSQL(steps[0].Statement(enum)))
		default:
			result = append(result, ast.NewRawSQL(pgtypeaccess.Block(enum, steps)))
		}
	}
	return result
}

// enumUsage takes from a new type the USAGE the old one did not give, and gives
// what is missing: from and to every role in statements, and for one role in
// steps. created is what the default privileges of creator change on a type it
// creates.
func enumUsage(access catalog.TypeAccess, enum string, created []catalog.CreationPrivilege, creator string) (statements []ast.Node, steps []pgtypeaccess.Step) {
	everybody := !access.Changed || slices.ContainsFunc(access.Usage, func(grant catalog.TypeGrant) bool { return grant.Grantee == "" })
	withheld := slices.ContainsFunc(created, func(given catalog.CreationPrivilege) bool { return given.Withheld && given.Role == "PUBLIC" })
	switch {
	case !everybody:
		statements = append(statements, ast.NewRawSQL(fmt.Sprintf("REVOKE USAGE ON TYPE %s FROM PUBLIC", enum)))
	case withheld:
		statements = append(statements, ast.NewRawSQL(fmt.Sprintf("GRANT USAGE ON TYPE %s TO PUBLIC", enum)))
	}
	for _, given := range created {
		if given.Withheld || given.Role == "PUBLIC" || given.Role == creator || given.Role == access.Owner {
			continue
		}
		at := slices.IndexFunc(access.Usage, func(grant catalog.TypeGrant) bool { return grant.Grantee == given.Role })
		switch {
		case at < 0:
			steps = append(steps, pgtypeaccess.Step{Action: pgtypeaccess.RevokeUsage, Role: given.Role})
		case given.WithOption && !access.Usage[at].Grantable:
			steps = append(steps, pgtypeaccess.Step{Action: pgtypeaccess.RevokeOption, Role: given.Role})
		}
	}
	for _, grant := range access.Usage {
		switch {
		case grant.Grantee == "":
		case grant.Grantable:
			steps = append(steps, pgtypeaccess.Step{Action: pgtypeaccess.GrantUsageWithOption, Role: grant.Grantee})
		default:
			steps = append(steps, pgtypeaccess.Step{Action: pgtypeaccess.GrantUsage, Role: grant.Grantee})
		}
	}
	return statements, steps
}
