package sqlschema

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/schemamodel"
)

// appendRoleMembership declares the membership a GRANT of a role states, `GRANT
// role TO member`, as the statement `ptah db read` prints for one. The model
// holds a membership on its member, as member_of does in the other schema
// sources, so the member is a role the document declares before the GRANT,
// in this file or an earlier one. The role granted need not be declared, as a
// member_of entry need not name a declared role.
//
// A role the document makes a member owns its memberships (see
// [schemamodel.Role.OwnsMemberships]): a membership the server holds in
// another declared role and no GRANT states is planned away. A role no GRANT
// names says nothing about its memberships, because a SQL file has no
// statement that states an empty list.
//
// The same membership granted twice with different options is refused, as
// member_of refuses it.
func appendRoleMembership(
	database *schemamodel.Database, document *Document, node *ast.GrantRoleMembershipNode, dialect string,
) error {
	member, group := roleName(dialect, node.Member), roleName(dialect, node.Role)
	role := declaredRole(member, database, document.base)
	if role == nil {
		return fmt.Errorf(
			"%w: GRANT %s TO %s: no CREATE ROLE before it declares role %q, and a membership is declared on its member",
			ErrUnmodeledStatement, node.Role, node.Member, member)
	}
	options := schemamodel.RoleMembershipOptions{Admin: node.Admin, Inherit: node.Inherit, Set: node.Set}.Clone()
	if slices.Contains(role.MemberOf, group) {
		if !role.MemberOptions[group].Equal(options) {
			return fmt.Errorf("%w: GRANT %s TO %s states the membership again with different options",
				ErrUnmodeledStatement, node.Role, node.Member)
		}
		return nil
	}
	role.MemberOf = append(role.MemberOf, group)
	if !options.IsZero() {
		if role.MemberOptions == nil {
			role.MemberOptions = make(map[string]schemamodel.RoleMembershipOptions)
		}
		role.MemberOptions[group] = options
	}
	return nil
}

// declaredRole returns the role named name that one of databases declares, or
// nil. A nil database is skipped.
func declaredRole(name string, databases ...*schemamodel.Database) *schemamodel.Role {
	for _, database := range databases {
		if database == nil {
			continue
		}
		for i := range database.Roles {
			if database.Roles[i].Name == name {
				return &database.Roles[i]
			}
		}
	}
	return nil
}
