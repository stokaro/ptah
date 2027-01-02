package mysql

import (
	"fmt"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/internal/tablelookup"
)

// grantKeysFirst plans, before the foreign keys, the grants one of them needs
// ([tablelookup.IsKeyGrant]), and returns diff without them. Oracle asks the
// owner of the referencing table for REFERENCES on a table of another account,
// and answers ORA-00942 to the key without it, measured on 23.26. Each
// statement before the key has committed by then. A privilege the plan also
// revokes stays where the revoke and the grant are ordered
// ([Planner.planColumnRevokes]).
func (p *Planner) grantKeysFirst(result []ast.Node, diff *difftypes.SchemaDiff) ([]ast.Node, *difftypes.SchemaDiff) {
	if p.targetDialect() != platform.Oracle || !p.capabilities().Has(capability.RoleManagement) {
		return result, diff
	}
	names := newColumnSpellings(diff, p.targetDialect())
	scope := tablelookup.SessionScopeOf(p.targetDialect(), diff.EffectiveIdentifierSemantics(p.targetDialect()))
	revoked := make(map[revokedPrivilege]bool, len(diff.GrantsRemoved))
	for _, grant := range diff.GrantsRemoved {
		revoked[names.revokedPrivilege(grant)] = true
	}
	var ahead, later []difftypes.GrantRef
	for _, grant := range diff.GrantsAdded {
		if tablelookup.IsKeyGrant(diff.DeclaredTables, grant.Role, grant.Privilege, grant.ObjectName, scope) && !revoked[names.revokedPrivilege(grant)] {
			ahead = append(ahead, grant)
			continue
		}
		later = append(later, grant)
	}
	if len(ahead) == 0 {
		return result, diff
	}
	remaining := *diff
	remaining.GrantsAdded = later
	return p.grantPrivileges(result, diff, ahead), &remaining
}

// Oracle revokes a privilege from the whole table, including every column.
// Revoke once and restore the retained rows before adding new grants. Keep
// unrelated revokes in their usual position after object drops.
func (p *Planner) planColumnRevokes(result []ast.Node, diff *difftypes.SchemaDiff) ([]ast.Node, *difftypes.SchemaDiff, error) {
	if p.targetDialect() != platform.Oracle || len(diff.GrantsRemoved) == 0 {
		return result, diff, nil
	}
	names := newColumnSpellings(diff, p.targetDialect())
	affected := make(map[revokedPrivilege]bool)
	for _, grant := range diff.CurrentGrants {
		if grant.Column != "" {
			affected[names.revokedPrivilege(grant)] = true
		}
	}
	for _, grant := range diff.GrantsRemoved {
		if grant.Column != "" {
			affected[names.revokedPrivilege(grant)] = true
		}
	}
	for _, grant := range diff.GrantsAdded {
		if grant.Column != "" {
			affected[names.revokedPrivilege(grant)] = true
		}
	}
	if len(affected) == 0 {
		return result, diff, nil
	}
	dropped := p.droppedObjects(diff)
	remaining := *diff
	remaining.GrantsRemoved = nil
	revoked := make(map[revokedPrivilege]bool)
	removed := make(map[columnGrant]bool)
	for _, grant := range diff.GrantsRemoved {
		key := names.revokedPrivilege(grant)
		if !affected[key] {
			remaining.GrantsRemoved = append(remaining.GrantsRemoved, grant)
			continue
		}
		removed[names.columnGrant(grant)] = true
		if revoked[key] || dropped.holds(grant) {
			continue
		}
		switch strings.ToUpper(grant.Privilege) {
		case "INSERT", "UPDATE", "REFERENCES":
		default:
			return nil, nil, fmt.Errorf("%w: Oracle has no column privilege %s", ptaherr.ErrUnsupportedFeature, grant.Privilege)
		}
		revoked[key] = true
		result = append(result, ast.NewRevokePrivilege(grant.Role, grant.ObjectType, grant.ObjectName, []string{grant.Privilege}))
	}
	var kept []difftypes.GrantRef
	for _, held := range diff.CurrentGrants {
		if !revoked[names.revokedPrivilege(held)] {
			continue
		}
		if held.WithOption {
			return nil, nil, fmt.Errorf("%w: revoking %s on %s from %s would also remove a grant option and could revoke dependent grants", ptaherr.ErrUnsupportedFeature, held.Privilege, held.ObjectName, held.Role)
		}
		if !removed[names.columnGrant(held)] {
			kept = append(kept, held)
		}
	}
	return p.grantPrivileges(result, diff, kept), &remaining, nil
}
