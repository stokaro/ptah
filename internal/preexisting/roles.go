package preexisting

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/identifier"
)

// LeaveOutRoles removes from after, the read of a replayed history, each role
// that held, the read of the same database before the replay, holds too, and
// returns the identities of the roles it removed, in the order after lists
// them. dialect gives the identities their identifier rules.
//
// A role belongs to the server on every engine that reads one into a
// schema, so the reset before a replay leaves it in place: a MySQL, MariaDB,
// ClickHouse or PostgreSQL server holds roles of other databases and of
// earlier runs, and written from after, the checkpoint creates each of them
// wherever it is applied. A role that held does not hold, the replay created,
// and it stays.
//
// A held role that a grant, a membership, an owner or a row-level security
// policy the replay created names also stays: the history refers to it, so the
// file needs it, as it does when the history creates the role with IF NOT
// EXISTS on a server an earlier run left it on. What the replay created is
// what after holds and held does not; a policy is always the replay's, since
// the reset drops the tables policies belong to. The grants and memberships
// that name a removed role are removed with it: by the rule above, held holds
// each of them too.
func LeaveOutRoles(dialect string, held, after *catalog.Database) []objectidentity.ID {
	if held == nil || after == nil || len(held.Roles) == 0 {
		return nil
	}
	before := make(map[string]bool, len(held.Roles))
	for _, role := range held.Roles {
		before[role.Name] = true
	}
	named := rolesNamedByTheReplay(held, after)
	builder := objectidentity.NewBuilder(identifier.ForDialect(dialect))
	removed := make(map[string]bool)
	var leftOut []objectidentity.ID
	for _, role := range after.Roles {
		if before[role.Name] && !named[role.Name] {
			removed[role.Name] = true
			leftOut = append(leftOut, builder.Role(role.Name))
		}
	}
	if len(leftOut) == 0 {
		return nil
	}
	after.Roles = slices.DeleteFunc(slices.Clone(after.Roles), func(role catalog.Role) bool { return removed[role.Name] })
	after.Grants = slices.DeleteFunc(slices.Clone(after.Grants), func(grant catalog.Grant) bool { return removed[grant.Role] })
	after.RoleMemberships = slices.DeleteFunc(slices.Clone(after.RoleMemberships), func(membership catalog.RoleMembership) bool {
		return removed[membership.Role] || removed[membership.Member]
	})
	return leftOut
}

// membershipKey identifies a membership: the role and the member it is
// granted to.
type membershipKey struct{ role, member string }

// ownerKey identifies an owner record: the object and the role that owns it.
type ownerKey struct{ kind, schema, name, owner string }

// rolesNamedByTheReplay returns the names of the roles that a grant, a
// membership, an owner record or a row-level security policy of after names,
// where held has no such grant, membership or owner record.
func rolesNamedByTheReplay(held, after *catalog.Database) map[string]bool {
	grants := make(map[catalog.Grant]bool, len(held.Grants))
	for _, grant := range held.Grants {
		grants[grant] = true
	}
	memberships := make(map[membershipKey]bool, len(held.RoleMemberships))
	for _, membership := range held.RoleMemberships {
		memberships[membershipKey{membership.Role, membership.Member}] = true
	}
	owners := make(map[ownerKey]bool, len(held.ObjectOwners))
	for _, owner := range held.ObjectOwners {
		owners[ownerKey{owner.Kind, owner.Schema, owner.Name, owner.Owner}] = true
	}
	named := make(map[string]bool)
	for _, grant := range after.Grants {
		if !grants[grant] {
			named[grant.Role] = true
		}
	}
	for _, membership := range after.RoleMemberships {
		if !memberships[membershipKey{membership.Role, membership.Member}] {
			named[membership.Role], named[membership.Member] = true, true
		}
	}
	for _, owner := range after.ObjectOwners {
		if !owners[ownerKey{owner.Kind, owner.Schema, owner.Name, owner.Owner}] {
			named[owner.Owner] = true
		}
	}
	for _, policy := range after.RLSPolicies {
		for role := range strings.SplitSeq(policy.ToRoles, ",") {
			named[strings.Trim(strings.TrimSpace(role), `"`)] = true
		}
	}
	return named
}
