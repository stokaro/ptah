package schemasecurity

import (
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/feature/pgpolicy"
	"ptah.run/migration/risk"
)

// findRLSBypasses measures privileges held without switching roles.
// SET ROLE would replace the current role's BYPASSRLS attribute.
func findRLSBypasses(db *schemamodel.Database, opts Options) []Finding {
	bypass := make(map[string]bool)
	for _, role := range db.Roles {
		if role.BypassRLS {
			bypass[role.Name] = true
		}
	}
	if opts.Reach != nil {
		for _, role := range opts.Reach.Principals {
			if role.BypassRLS {
				bypass[role.Name] = true
			}
		}
	}
	if len(bypass) == 0 {
		return nil
	}
	protected := make(map[string]bool)
	for _, enabled := range db.RLSEnabledTables {
		protected[relationKey(enabled.Table, opts.DefaultSchema)] = true
	}
	for _, table := range db.Tables {
		state, found, err := schemaext.FacetAs[*pgpolicy.DesiredTableState](table.Facets, pgpolicy.TableStateKind)
		if err == nil && found && state.Enabled {
			protected[relationKey(table.QualifiedName(), opts.DefaultSchema)] = true
		}
	}
	var findings []Finding
	for role := range bypass {
		tables := reachableBypassTables(db, opts, role)
		for table := range tables {
			if !protected[relationKey(table, opts.DefaultSchema)] {
				continue
			}
			findings = append(findings, Finding{
				Code: "RLS01", Severity: risk.Warning, Subject: Subject{Kind: "table", Name: table}, Detail: Detail{Roles: []string{role}},
				Message:    "role " + role + " can reach " + table + " with BYPASSRLS and bypass its row security policies",
				Suggestion: "review whether the role needs BYPASSRLS or revoke its access to the table",
			})
		}
	}
	return findings
}

func reachableBypassTables(db *schemamodel.Database, opts Options, role string) map[string]bool {
	tables := make(map[string]bool)
	if reach := opts.Reach; reach != nil {
		inherited := roleClosure(role, reach.Memberships, func(m ReachMembership) bool { return !m.CannotInherit })
		inherited[publicRole] = !reach.PublicIsRole
		access := roleAccess{subject: role, usable: inherited, switchable: map[string]bool{role: true}, everyRole: !reach.PublicIsRole}
		_, super := reachSubjects(reach)
		reached := reachedRelations(reach, indexRelations(reach.Relations), access, super, nil)
		for _, set := range []ruleReach{reached.read, reached.write} {
			for rel := range set.relations {
				tables[qualifiedName(rel.Schema, rel.Name)] = true
			}
		}
	} else {
		for _, grant := range db.Grants {
			if grant.Role == role || grant.Role == publicRole && !opts.PublicIsRole {
				tables[grant.OnTable] = true
			}
		}
	}

	return tables
}
