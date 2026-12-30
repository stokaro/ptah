package planner

import (
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
)

// ValidateStatementClauses checks explicit diff requests even on an empty
// plan. A server profile can narrow the guards a dialect supports.
func ValidateStatementClauses(dialect string, caps capability.Capabilities, policy planext.StatementClauses) error {
	if policy == (planext.StatementClauses{}) {
		return nil
	}
	d, _ := platform.Lookup(dialect)
	supported := d.DiffClauses
	guards := !supported.VersionedGuards || caps.Has(capability.ObjectExistenceGuards)
	requests := []struct {
		name               string
		requested, allowed bool
	}{
		{"add_table.if_not_exists", policy.AddTableIfNotExists, guards && supported.AddTableIfNotExists},
		{"add_column.if_not_exists", policy.AddColumnIfNotExists, supported.AddColumnIfNotExists},
		{"add_index.if_not_exists", policy.AddIndexIfNotExists, guards && supported.AddIndexIfNotExists},
		{"drop_table.if_exists", policy.DropTableIfExists, guards && supported.DropTableIfExists},
		{"drop_table.cascade", policy.DropTableCascade, supported.DropTableCascade},
		{"materialized.with_no_data", policy.MaterializedWithNoData, supported.MaterializedWithNoData && caps.Has(capability.MaterializedViews)},
	}
	for _, r := range requests {
		if r.requested && !r.allowed {
			return fmt.Errorf("%w: diff.%s is unavailable on %s", ptaherr.ErrUnsupportedFeature, r.name, dialect)
		}
	}
	return nil
}

// applyStatementClauses runs after shaping. Only actual table additions and
// removals may take guards or CASCADE. A temporary copy in a table rebuild
// must fail if its name already exists.
func applyStatementClauses(nodes []ast.Node, diff *difftypes.SchemaDiff, s identifier.Semantics, p planext.StatementClauses) {
	if p == (planext.StatementClauses{}) {
		return
	}
	tableNames := func(names []string) map[string]bool {
		keys := make(map[string]bool, len(names))
		for _, name := range names {
			keys[s.QualifiedTableIdentityKey(name)] = true
		}
		return keys
	}
	created := tableNames(diff.TablesAdded.Names())
	removed := tableNames(diff.TablesRemoved.Names())
	for _, node := range nodes {
		switch n := node.(type) {
		case *ast.CreateTableNode:
			if p.AddTableIfNotExists && created[s.QualifiedTableIdentityKey(n.Name)] {
				n.IfNotExists = true
			}
		case *ast.DropTableNode:
			if slices.ContainsFunc(n.TableNames(), func(name string) bool { return !removed[s.QualifiedTableIdentityKey(name)] }) {
				continue
			}
			n.IfExists = n.IfExists || p.DropTableIfExists
			n.Cascade = n.Cascade || p.DropTableCascade
		case *ast.AlterTableNode:
			guardAlterAdds(n.Operations, p)
			guardAlterAdds(n.OneStatement, p)
		case *ast.IndexNode:
			if p.AddIndexIfNotExists {
				n.IfNotExists, n.ExplicitGuard = true, true
			}
		case *ast.CreateMaterializedViewNode:
			n.WithNoData = n.WithNoData || p.MaterializedWithNoData
		}
	}
}

func guardAlterAdds(operations []ast.AlterOperation, p planext.StatementClauses) {
	for _, op := range operations {
		switch add := op.(type) {
		case *ast.AddColumnOperation:
			add.IfNotExists = add.IfNotExists || p.AddColumnIfNotExists
		case *ast.AddIndexOperation:
			if add.Index != nil && p.AddIndexIfNotExists {
				add.Index.IfNotExists, add.Index.ExplicitGuard = true, true
			}
		}
	}
}
