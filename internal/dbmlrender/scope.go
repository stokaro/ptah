package dbmlrender

import (
	"slices"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaexport"
)

// tableScope answers which declared tables the include and exclude lists leave
// out of the document.
type tableScope struct {
	tables   []schemamodel.Table
	declared map[string]struct{}
	leftOut  map[string]bool
}

func newTableScope(db *schemamodel.Database, opts Options) tableScope {
	scope := tableScope{
		tables:   db.Tables,
		declared: make(map[string]struct{}, len(db.Tables)),
		leftOut:  make(map[string]bool),
	}
	for _, table := range db.Tables {
		scope.declared[table.QualifiedName()] = struct{}{}
		scope.leftOut[table.QualifiedName()] = true
	}
	for _, table := range schemaexport.SelectTables(db, schemaexport.Options{
		IncludeTables: opts.IncludeTables, ExcludeTables: opts.ExcludeTables,
	}) {
		delete(scope.leftOut, table.QualifiedName())
	}
	return scope
}

// leavesOut reports whether name, as current refers to it, is a declared table
// that is not in the document. A name no table has is not the filter's doing,
// and a view, which owns triggers and grants too, is never left out.
func (s tableScope) leavesOut(current schemamodel.Table, name string) bool {
	if len(s.leftOut) == 0 {
		return false
	}
	return s.leftOut[schemaexport.ResolveReferenceTable(s.tables, s.declared, current, name)]
}

// families returns a copy of db without the triggers, policies, grants and
// managed rows of the tables that are left out. They are missing from the
// document because the caller asked for it, so they are no loss of the format.
func (s tableScope) families(db *schemamodel.Database) *schemamodel.Database {
	if len(s.leftOut) == 0 {
		return db
	}
	unscoped := schemamodel.Table{}
	grant := func(grant schemamodel.Grant) bool { return s.leavesOut(unscoped, grant.OnTable) }
	kept := *db
	kept.Triggers = without(db.Triggers, func(trigger schemamodel.Trigger) bool { return s.leavesOut(unscoped, trigger.Table) })
	kept.RLSPolicies = without(db.RLSPolicies, func(policy schemamodel.RLSPolicy) bool { return s.leavesOut(unscoped, policy.Table) })
	kept.ManagedData = without(db.ManagedData, func(rows schemamodel.ManagedData) bool {
		return s.leavesOut(schemamodel.Table{Schema: rows.Schema}, rows.Table)
	})
	kept.Grants = without(db.Grants, grant)
	kept.RevokedGrants = without(db.RevokedGrants, grant)
	kept.DeniedGrants = without(db.DeniedGrants, grant)
	return &kept
}

func without[T any](items []T, drop func(T) bool) []T {
	return slices.DeleteFunc(slices.Clone(items), drop)
}
