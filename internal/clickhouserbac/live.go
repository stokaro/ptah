package clickhouserbac

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
)

// ValidateLive refuses live ClickHouse state Ptah cannot compare against a
// declaration, and returns nil for every other dialect.
//
// The first shape is the one thing about ClickHouse grants that does not
// transfer from PostgreSQL: a PARTIAL REVOKE. Measured on 26.7.3.19,
//
//	GRANT SELECT ON db.* TO r ; REVOKE SELECT ON db.t FROM r
//
// leaves TWO rows in system.grants — the grant with is_partial_revoke = 0 and a
// second row with is_partial_revoke = 1 — and the role's effective privileges
// are the first minus the second. SHOW GRANTS prints both lines.
//
// Ptah's grant model has no shape for an exception. A declaration says "this
// role holds SELECT on db.*", and it cannot say "…except on db.t". So the
// comparator, seeing the grant row it recognizes and nothing it can attach the
// exception to, would compare equal and plan nothing — leaving Ptah silently
// tolerating a privilege reduction nobody declared, on a role it manages. That
// is worse than refusing, because it reads as convergence.
//
// The refusal is scoped to MANAGED roles, the same boundary
// migration/schemadiff/internal/compare draws for revocation: a partial revoke
// on a role no declaration names is somebody else's arrangement and is left
// alone.
//
// The second shape is a WILDCARD grant, `GRANT SELECT ON db.logs_* TO r`,
// which reaches every table whose name begins with the prefix, the ones nobody
// has created yet included. A declaration has no spelling for it, so a managed
// role that holds one has privileges the schema does not state and Ptah cannot
// name. Revoking the row by its name is no way out: measured on 24.10 and
// 26.12, `REVOKE SELECT ON db.logs_ FROM r` keeps the wildcard grant and adds a
// partial revoke beside it.
//
// The third shape is a declared revoke on a table the role keeps through a
// grant on its whole database or on a prefix of the table's name, for any
// role; see [revokesUnderWiderGrants].
func ValidateLive(dialect string, desired *schemamodel.Database, current *catalog.Database) error {
	if platform.NormalizeDialect(dialect) != platform.ClickHouse {
		return nil
	}
	if desired == nil || current == nil {
		return nil
	}

	managed := make(map[string]bool, len(desired.Roles))
	for _, role := range desired.Roles {
		managed[role.Name] = true
	}

	unmodeled := slices.DeleteFunc(slices.Clone(current.Grants), func(grant catalog.Grant) bool {
		return !grant.IsPartialRevoke && !grant.Wildcard || !managed[grant.Role]
	})
	slices.SortFunc(unmodeled, func(a, b catalog.Grant) int {
		return cmp.Or(
			cmp.Compare(a.Role, b.Role),
			cmp.Compare(a.Privilege, b.Privilege),
			cmp.Compare(a.Schema, b.Schema),
			cmp.Compare(a.ObjectName, b.ObjectName),
		)
	})

	problems := make([]error, 0, len(unmodeled))
	for _, grant := range unmodeled {
		if !grant.IsPartialRevoke {
			problems = append(problems, fmt.Errorf(
				"role %q holds %s on %s: Ptah manages ClickHouse grants on one database or one table, not wildcard scopes, "+
					"so it cannot describe this role's effective privileges — grant it on each table that needs it, "+
					"or stop declaring the role",
				grant.Role, grant.Privilege, DescribeLive(grant)))
			continue
		}
		problems = append(problems, fmt.Errorf(
			"role %q carries a partial revoke of %s on %s: Ptah manages ClickHouse grants, not grants with exceptions, "+
				"so it cannot describe this role's effective privileges — remove the partial revoke, or stop declaring the role",
			grant.Role, grant.Privilege, DescribeLive(grant)))
	}
	problems = append(problems, revokesUnderWiderGrants(desired, current, managed)...)
	return errors.Join(problems...)
}

// revokesUnderWiderGrants refuses a declared revoke on a table where the role
// keeps a grant of the same privilege, or of any privilege for ALL, on the
// table's whole database or on a prefix of the table's name.
//
// A grant on db.* covers every table in db, and the catalog reports it once, on
// the database. A revoke on db.t therefore finds no row on the table to take:
// measured on ClickHouse 26.10, after `GRANT SELECT ON db.* TO r` the plan for
// `REVOKE ALL ON t FROM r` revokes nothing, a member keeps reading t, and the
// next plan reads as synced. Taking t out of the database grant would leave a
// partial revoke, which Ptah does not model.
//
// A database grant the plan removes does not keep the table: an undeclared
// grant on a role the schema manages. A wildcard grant on such a role is
// refused by itself. A grant on `*.*` is outside the read, so
// it is not seen here.
func revokesUnderWiderGrants(desired *schemamodel.Database, current *catalog.Database, managed map[string]bool) []error {
	var problems []error
	for _, revoke := range desired.RevokedGrants {
		if revoke.OnTable == "" || revoke.OnSchema != "" {
			continue
		}
		for _, grant := range current.Grants {
			if !keepsTable(revoke, grant) || (managed[grant.Role] && (grant.Wildcard || !declaresOnDatabase(desired.Grants, grant))) {
				continue
			}
			table := revoke.OnTable
			if !strings.Contains(table, ".") {
				table = ScopeOfLive(grant).Database + "." + table
			}
			if grant.Wildcard {
				problems = append(problems, fmt.Errorf(
					"role %q holds %s on %s, which covers %s, so a revoke on the table cannot take it: "+
						"ClickHouse keeps the wildcard grant and Ptah does not model a partial revoke — "+
						"take the wildcard grant away, or grant %s on each table that needs it",
					grant.Role, grant.Privilege, DescribeLive(grant), table, grant.Privilege))
				continue
			}
			problems = append(problems, fmt.Errorf(
				"role %q holds %s on %s.*, which covers %s, so a revoke on the table cannot take it: "+
					"ClickHouse keeps the database grant and Ptah does not model a partial revoke — "+
					"revoke %s on %s.* instead, or grant it on each table that needs it",
				grant.Role, grant.Privilege, grant.ObjectName, table, grant.Privilege, grant.ObjectName))
		}
	}
	return problems
}

// keepsTable reports whether live is a grant on a whole database, or on a
// prefix of a table's name, that gives the role of revoke a privilege revoke
// takes on its table. An unqualified table is in the connected database, the
// only one the catalog reads grants for.
func keepsTable(revoke schemamodel.Grant, live catalog.Grant) bool {
	database, table, qualified := strings.Cut(revoke.OnTable, ".")
	if !qualified {
		table = revoke.OnTable
	}
	held := ScopeOfLive(live)
	return (held.Table == "" || live.Wildcard && strings.HasPrefix(table, held.Table)) && !live.IsPartialRevoke &&
		live.Role == revoke.Role && (!qualified || held.Database == database) &&
		revokeNames(revoke.Privileges, live.Privilege)
}

// revokeNames reports whether a revoke of privileges takes privilege.
func revokeNames(privileges []string, privilege string) bool {
	return slices.ContainsFunc(privileges, func(name string) bool {
		name = strings.ToUpper(strings.TrimSpace(name))
		return name == "ALL" || name == "ALL PRIVILEGES" || name == privilege
	})
}

// declaresOnDatabase reports whether a declared grant gives the live
// database-scope grant's privilege, or ALL, to its role on its database.
func declaresOnDatabase(grants []schemamodel.Grant, live catalog.Grant) bool {
	return slices.ContainsFunc(grants, func(grant schemamodel.Grant) bool {
		return grant.Role == live.Role && grant.OnSchema == live.ObjectName && grant.OnTable == "" &&
			revokeNames(grant.Privileges, live.Privilege)
	})
}
