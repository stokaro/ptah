package oracle

import (
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/engine/builtin/internal/dialects/internal/grantrefusal"
)

func (r *Renderer) renderGrantRoleMembership(n *ast.GrantRoleMembershipNode) error {
	caps := r.capabilities()
	if !caps.Has(capability.RoleMembership) {
		return grantrefusal.Membership(r.Dialect(), caps, "ADD "+n.Member+" TO "+n.Role)
	}
	if n.Inherit != nil || n.Set != nil {
		return grantrefusal.MembershipOption(r.Dialect(), caps, capability.RoleMembershipInheritSet, n.Role, n.Member, "INHERIT or SET")
	}
	if n.Admin != nil && !caps.Has(capability.RoleMembershipAdmin) {
		return grantrefusal.MembershipOption(r.Dialect(), caps, capability.RoleMembershipAdmin, n.Role, n.Member, "ADMIN")
	}
	if n.Comment != "" {
		r.w.WriteLinef("-- %s", n.Comment)
	}
	clause := ""
	if n.Admin != nil && *n.Admin {
		clause = " WITH ADMIN OPTION"
	}
	r.w.WriteLinef("GRANT %s TO %s%s;", escapeIdentifier(n.Role), escapeIdentifier(n.Member), clause)
	return nil
}

func (r *Renderer) renderRevokeRoleMembership(n *ast.RevokeRoleMembershipNode) error {
	if !r.capabilities().Has(capability.RoleMembership) {
		return grantrefusal.Membership(r.Dialect(), r.capabilities(), "DROP "+n.Member+" FROM "+n.Role)
	}
	if n.AdminOptionFor {
		return fmt.Errorf("%w: %s cannot revoke ADMIN alone on %s", ptaherr.ErrUnsupportedFeature, r.Dialect(), n.Role)
	}
	if n.Comment != "" {
		r.w.WriteLinef("-- %s", n.Comment)
	}
	r.w.WriteLinef("REVOKE %s FROM %s;", escapeIdentifier(n.Role), escapeIdentifier(n.Member))
	return nil
}
