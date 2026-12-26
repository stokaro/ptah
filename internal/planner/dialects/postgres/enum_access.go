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
// it, and lets every role use it.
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
		if access.Changed && !slices.ContainsFunc(access.Usage, func(grant catalog.TypeGrant) bool { return grant.Grantee == "" }) {
			result = append(result, ast.NewRawSQL(fmt.Sprintf("REVOKE USAGE ON TYPE %s FROM PUBLIC", enum)))
		}
		for _, grant := range access.Usage {
			if grant.Grantee == "" {
				continue
			}
			statement := fmt.Sprintf("GRANT USAGE ON TYPE %s TO %s", enum, quotePostgresIdentifier(grant.Grantee))
			if grant.Grantable {
				statement += " WITH GRANT OPTION"
			}
			result = append(result, ast.NewRawSQL(statement))
		}
		if access.Owner != "" && diff.ConnectedRole != "" && access.Owner != diff.ConnectedRole {
			result = append(result, ast.NewRawSQL(fmt.Sprintf("ALTER TYPE %s OWNER TO %s", enum, quotePostgresIdentifier(access.Owner))))
		}
	}
	return result
}
