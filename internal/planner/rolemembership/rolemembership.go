// Package rolemembership turns the membership changes of a schema diff into
// the statement nodes the PostgreSQL, MySQL and ClickHouse planners plan.
//
// The three engines share one shape (`GRANT role TO member`, `REVOKE role FROM
// member`) and differ in how an option leaves a membership. That difference is
// a [Withdrawal], chosen by the planner from what its target measured, and not
// a dialect name.
package rolemembership

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform/capability"
)

// Withdrawal is how a target takes the admin option off a membership that
// stays.
type Withdrawal int

const (
	// RevokeOptionFor writes `REVOKE ADMIN OPTION FOR role FROM member`, which
	// keeps the membership. PostgreSQL and ClickHouse accept it; measured on
	// PostgreSQL 14.25 and 16 and on ClickHouse 26.10.
	RevokeOptionFor Withdrawal = iota
	// RevokeAndGrant revokes the membership and grants it again without the
	// option. MySQL has no statement that revokes the option alone: measured
	// on 8.4, `REVOKE ADMIN OPTION FOR` is a syntax error and a plain GRANT
	// on a membership that holds the option leaves it on.
	RevokeAndGrant
)

// Plan returns the statements that change the memberships of diff, ordered
// so that a statement that fails leaves each member with at least the
// memberships it held.
//
// MySQL and ClickHouse commit each GRANT and REVOKE as it runs, so a plan that
// stops halfway keeps what ran before. A REVOKE written ahead of a GRANT that
// then fails leaves the member without the old membership and without the new
// one: measured on MySQL 8.4, `REVOKE writer2 FROM app2` and a GRANT that
// failed with error 3523 left app2 without writer2 (stokaro/ptah#7063). So the
// grants run first: the memberships the diff adds, then the option changes that
// keep the membership. The revokes follow, then the grants that wait for them
// ([difftypes.RoleMembershipRef.AfterRevokes]), and last the memberships the
// target revokes and grants again to take an option off, see [RevokeAndGrant].
// A failed revoke leaves an extra membership, which the next plan takes away.
// PostgreSQL runs the plan in one transaction, and the order costs it nothing.
//
// A target with [capability.RoleMembershipInheritSet] changes every differing
// option with one GRANT that names it, because PostgreSQL 16 updates the
// membership in place. A target without it changes the admin option only, as
// withdrawal says.
func Plan(diff *difftypes.SchemaDiff, caps capability.Capabilities, withdrawal Withdrawal) []ast.Node {
	var grants, optionRevokes, revokes, waiting, regrants []ast.Node
	for _, membership := range diff.RoleMembershipsAdded {
		grant := ast.NewGrantRoleMembership(membership.Role, membership.Member).
			SetOptions(membership.Options.Admin, membership.Options.Inherit, membership.Options.Set)
		if !membership.AfterRevokes {
			grants = append(grants, grant)
			continue
		}
		waiting = append(waiting, ast.NewComment(fmt.Sprintf("WARNING: %s joins %s after the revokes above, because "+
			"granted before them it would close a loop of role memberships, which the server refuses. Where the server "+
			"commits each statement as it runs, a failure here leaves %s without the memberships they took away",
			membership.Member, membership.Role, membership.Member)), grant)
	}
	for _, change := range diff.RoleMembershipsModified {
		switch nodes := modification(change, caps, withdrawal); {
		case len(nodes) > 1:
			regrants = append(regrants, nodes...)
		case len(nodes) == 1 && isRevoke(nodes[0]):
			optionRevokes = append(optionRevokes, nodes...)
		default:
			grants = append(grants, nodes...)
		}
	}
	for _, membership := range diff.RoleMembershipsRemoved {
		revokes = append(revokes, ast.NewRevokeRoleMembership(membership.Role, membership.Member))
	}
	return slices.Concat(grants, optionRevokes, revokes, waiting, regrants)
}

func isRevoke(node ast.Node) bool {
	_, revoke := node.(*ast.RevokeRoleMembershipNode)
	return revoke
}

func modification(change difftypes.RoleMembershipChange, caps capability.Capabilities, withdrawal Withdrawal) []ast.Node {
	admin := differing(change.From.Admin, change.To.Admin)
	if caps.Has(capability.RoleMembershipInheritSet) {
		inherit := differing(change.From.Inherit, change.To.Inherit)
		set := differing(change.From.Set, change.To.Set)
		if admin == nil && inherit == nil && set == nil {
			return nil
		}
		return []ast.Node{ast.NewGrantRoleMembership(change.Role, change.Member).SetOptions(admin, inherit, set)}
	}
	switch {
	case admin == nil:
		return nil
	case *admin:
		return []ast.Node{ast.NewGrantRoleMembership(change.Role, change.Member).SetOptions(admin, nil, nil)}
	case withdrawal == RevokeOptionFor:
		return []ast.Node{ast.NewRevokeRoleMembership(change.Role, change.Member).SetAdminOptionFor(true)}
	default:
		return []ast.Node{
			ast.NewComment(fmt.Sprintf("WARNING: %s holds no %s between the next two statements, and keeps none "+
				"if the second one fails, because the server commits each statement as it runs. The order cannot "+
				"change: the server has no statement that takes the admin option alone, and a GRANT leaves it on",
				change.Member, change.Role)),
			ast.NewRevokeRoleMembership(change.Role, change.Member),
			ast.NewGrantRoleMembership(change.Role, change.Member),
		}
	}
}

// differing returns the value an option takes when it differs from the one the
// database holds, and nil when it does not or the server does not report it.
func differing(from, to *bool) *bool {
	if from == nil || to == nil || *from == *to {
		return nil
	}
	return new(*to)
}
