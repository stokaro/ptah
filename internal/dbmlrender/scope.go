package dbmlrender

import (
	"slices"

	"ptah.run/core/platform"
	"ptah.run/core/platform/descriptor"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/schemaexport"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/tableref"
)

// tableScope answers which declared table a reference names, and which declared
// tables the include and exclude lists leave out of the document.
type tableScope struct {
	db      *schemamodel.Database
	dialect string
	leftOut map[string]bool
}

func newTableScope(db *schemamodel.Database, opts Options) tableScope {
	scope := tableScope{db: db, dialect: opts.Target, leftOut: make(map[string]bool)}
	for _, table := range db.Tables {
		scope.leftOut[table.QualifiedName()] = true
	}
	for _, table := range schemaexport.SelectTables(db, schemaexport.Options{
		IncludeTables: opts.IncludeTables, ExcludeTables: opts.ExcludeTables,
	}) {
		delete(scope.leftOut, table.QualifiedName())
	}
	return scope
}

// declared returns the declared table that name means where current refers to
// it, and false when it means none. The dialect decides: public.a is a table
// PostgreSQL has without a schema in the source, and SQLite reads Users as users.
func (s tableScope) declared(current schemamodel.Table, name string) (schemamodel.Table, bool) {
	if ref, ok := tableref.Parse(name); s.dialect == "" && ok && !ref.Qualified {
		return s.declaredBare(ref.Name)
	}
	resolved := tablelookup.ResolveReference(s.db.Tables, current, name, s.names(name))
	position := slices.IndexFunc(s.db.Tables, func(table schemamodel.Table) bool { return table.QualifiedName() == resolved })
	if position < 0 {
		return schemamodel.Table{}, false
	}
	return s.db.Tables[position], true
}

// declaredBare returns the table a name without a schema means where no dialect
// is known: the one declared without a schema, or the only one of that name.
// Between two schemas the engines disagree. MySQL takes the schema of the
// referencing table and PostgreSQL the search path, so the name stays as
// written.
func (s tableScope) declaredBare(name string) (schemamodel.Table, bool) {
	var found []schemamodel.Table
	for _, table := range s.db.Tables {
		if table.Name != name {
			continue
		}
		if table.Schema == "" {
			return table, true
		}
		found = append(found, table)
	}
	if len(found) != 1 {
		return schemamodel.Table{}, false
	}
	return found[0], true
}

// names is how the target reads name. A source read for no dialect may still
// write the default schema of one, so a schema that is the default of some
// dialect is taken as the one its tables without a schema are in.
func (s tableScope) names(name string) tablelookup.Scope {
	if s.dialect != "" {
		return tablelookup.ScopeOf(s.dialect, "")
	}
	ref, ok := tableref.Parse(name)
	if !ok || !slices.ContainsFunc(platform.Dialects().Dialects(), func(dialect descriptor.Dialect) bool {
		return dialect.DefaultSchema != "" && dialect.DefaultSchema == ref.Schema
	}) {
		return tablelookup.Scope{}
	}
	return tablelookup.Scope{DefaultSchema: ref.Schema}
}

// leavesOut reports whether name is the table of an object, such as a trigger
// or a grant, that is not in the document. A name no table has is not the
// filter's doing, and a view, which owns triggers and grants too, is never left
// out.
func (s tableScope) leavesOut(schema, name string) bool {
	if len(s.leftOut) == 0 || s.isView(name) {
		return false
	}
	table, found := s.declared(schemamodel.Table{Schema: schema}, name)
	return found && s.leftOut[table.QualifiedName()]
}

func (s tableScope) isView(name string) bool {
	return slices.ContainsFunc(s.db.Views, func(view schemamodel.View) bool { return view.Name == name }) ||
		slices.ContainsFunc(s.db.MaterializedViews, func(view schemamodel.MaterializedView) bool { return view.Name == name })
}

// families returns a copy of db without the triggers, policies, grants and
// managed rows of the tables that are left out. They are missing from the
// document because the caller asked for it, so they are no loss of the format.
func (s tableScope) families(db *schemamodel.Database) *schemamodel.Database {
	if len(s.leftOut) == 0 {
		return db
	}
	grant := func(grant schemamodel.Grant) bool { return s.leavesOut("", grant.OnTable) }
	kept := *db
	kept.Triggers = without(db.Triggers, func(trigger schemamodel.Trigger) bool { return s.leavesOut("", trigger.Table) })
	kept.RLSPolicies = without(db.RLSPolicies, func(policy schemamodel.RLSPolicy) bool { return s.leavesOut("", policy.Table) })
	kept.ManagedData = without(db.ManagedData, func(rows schemamodel.ManagedData) bool { return s.leavesOut(rows.Schema, rows.Table) })
	kept.Grants = without(db.Grants, grant)
	kept.RevokedGrants = without(db.RevokedGrants, grant)
	kept.DeniedGrants = without(db.DeniedGrants, grant)
	return &kept
}

func without[T any](items []T, drop func(T) bool) []T {
	return slices.DeleteFunc(slices.Clone(items), drop)
}
