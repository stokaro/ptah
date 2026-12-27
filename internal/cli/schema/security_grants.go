package schema

import (
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/schemamodel"
)

// withUndescribedGrants adds to grants, those a description of live states, the
// ones a description leaves out because no declaration can name what they are on:
// a wildcard grant of ClickHouse, and a grant on a table the read does not
// describe. A report on who may do what covers them. A wildcard is named with its
// `*`, as in app.logs_*, since no table of the bare name need exist.
func withUndescribedGrants(grants []schemamodel.Grant, live *catalog.Database) []schemamodel.Grant {
	for _, held := range live.Grants {
		if !undescribed(held) {
			continue
		}
		table := strings.EqualFold(held.ObjectType, "TABLE")
		grant := schemamodel.Grant{Role: held.Role, Privileges: []string{held.Privilege}, WithOption: held.WithOption, GrantedBy: held.GrantedBy}
		target := held.QualifiedTarget()
		if held.Wildcard {
			target += "*"
		}
		if table {
			grant.OnTable = target
		} else {
			grant.OnSchema = target
		}
		grants = append(grants, grant)
	}
	return grants
}

// undescribed reports a grant that a description leaves out although a role holds
// it.
func undescribed(grant catalog.Grant) bool {
	if grant.IsPartialRevoke || grant.Implicit || grant.Login {
		return false
	}
	return grant.Wildcard || grant.UndescribedObject && strings.EqualFold(grant.ObjectType, "TABLE")
}

// withUndescribedHolders is live with each role that holds such a grant among its
// roles. A read puts a role that nothing it describes refers to beside them.
func withUndescribedHolders(live *catalog.Database) *catalog.Database {
	holds := func(role catalog.Role) bool {
		return slices.ContainsFunc(live.Grants, func(grant catalog.Grant) bool { return grant.Role == role.Name && undescribed(grant) })
	}
	result := *live
	result.Roles, result.RolesOutOfScope = slices.Clone(live.Roles), nil
	for _, role := range live.RolesOutOfScope {
		if holds(role) {
			result.Roles = append(result.Roles, role)
			continue
		}
		result.RolesOutOfScope = append(result.RolesOutOfScope, role)
	}
	return &result
}

// withoutWildcards is live with each wildcard grant on tables as a grant on every
// table, view and materialized view it covers, for a rule that counts what a role
// reaches.
func withoutWildcards(live *catalog.Database) *catalog.Database {
	var covered []catalog.Grant
	for _, held := range live.Grants {
		if !held.Wildcard {
			covered = append(covered, held)
			continue
		}
		cover := func(schema, name string) {
			if strings.EqualFold(held.ObjectType, "TABLE") && schema == held.Schema && strings.HasPrefix(name, held.ObjectName) {
				grant := held
				grant.ObjectName, grant.Wildcard = name, false
				covered = append(covered, grant)
			}
		}
		for _, table := range live.Tables {
			cover(table.Schema, table.Name)
		}
		for _, view := range live.Views {
			cover(view.Schema, view.Name)
		}
		for _, view := range live.MatViews {
			cover(view.Schema, view.Name)
		}
	}
	result := *live
	result.Grants = covered
	return &result
}
