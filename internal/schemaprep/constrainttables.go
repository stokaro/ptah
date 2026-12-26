package schemaprep

import (
	"errors"
	"fmt"
	"slices"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/tableref"
)

// BindTableReferences resolves the references of database that name their
// relation in a way only the target can settle: scope is the session its names
// are read in. database is shared with other targets and is not modified: a
// change is made in a copy, and database itself is returned where there is
// none.
//
// A constraint whose table is qualified with the default schema belongs to a
// table declared without one. Exact case still matters, and an explicitly
// qualified declaration takes precedence. A grant and a trigger written
// without a schema beside a declared view of that name belong to the view or
// to a table of another schema; see [tablelookup.RelationReference].
// [schemamodel.Finalize] knows no target and leaves both as written.
func BindTableReferences(database *schemamodel.Database, scope tablelookup.Scope) *schemamodel.Database {
	if database == nil {
		return nil
	}
	bound := *database
	changed := rewrite(&bound.Constraints, func(constraint *schemamodel.Constraint) bool {
		ref, ok := tableref.Parse(constraint.Table)
		if !ok || !ref.Qualified {
			return false
		}
		return replaced(&constraint.Table, tablelookup.ResolveReference(database.Tables, schemamodel.Table{}, constraint.Table,
			tablelookup.Scope{DefaultSchema: scope.DefaultSchema}))
	})
	relation := func(name *string) bool {
		return replaced(name, tablelookup.RelationReference(database, *name, scope))
	}
	grant := func(grant *schemamodel.Grant) bool { return relation(&grant.OnTable) }
	changed = rewrite(&bound.Grants, grant) || changed
	changed = rewrite(&bound.RevokedGrants, grant) || changed
	changed = rewrite(&bound.DeniedGrants, grant) || changed
	changed = rewrite(&bound.Triggers, func(trigger *schemamodel.Trigger) bool { return relation(&trigger.Table) }) || changed
	if !changed {
		return database
	}
	return &bound
}

// replaced sets *name to value and reports whether that changed it.
func replaced(name *string, value string) bool {
	changed := *name != value
	*name = value
	return changed
}

// rewrite sets *values to a copy with change applied to each value, where change
// reports that it changed one, and reports whether it did. The slice *values
// held is not modified.
func rewrite[T any](values *[]T, change func(*T) bool) bool {
	copied := slices.Clone(*values)
	changed := false
	for i := range copied {
		changed = change(&copied[i]) || changed
	}
	if changed {
		*values = copied
	}
	return changed
}

// PrepareTableReferences is [BindTableReferences] over the whole declaration,
// which it then validates, before a selector can discard a constraint with no
// owner or read a grant or a trigger as one of another schema.
func PrepareTableReferences(database *schemamodel.Database, scope tablelookup.Scope) (*schemamodel.Database, error) {
	bound := BindTableReferences(database, scope)
	if err := ValidateConstraintTables(bound); err != nil {
		return nil, err
	}
	return bound, nil
}

// ErrUndeclaredConstraintTable is the class of a constraint whose table names
// no table the schema declares.
var ErrUndeclaredConstraintTable = errors.New("constraint names an undeclared table")

// ValidateConstraintTables refuses the first constraint of database, in
// declaration order, whose table names no table database declares. The match
// is [ConstraintBelongsToTable] over the table-scoped names
// [schemamodel.NormalizeTableScopedNames] resolves, so a bare name settles on
// the one table it names and letter case and schema count: a YAML constraint
// naming ITEMS for items, or other.items for app.items, names no table. A
// constraint naming no table belongs to its struct. A missing foreign key
// owner uses the same diagnostic as render validation. database is not
// modified. The error wraps
// [ErrUndeclaredConstraintTable].
//
// A render writes a primary key, unique key or CHECK inside the CREATE TABLE
// of its table, and a comparison plans it as a change of its table, so the
// constraint is in no statement of a render and in an ALTER TABLE of a table
// that does not exist in a plan. The render of a whole schema and the
// comparison of a desired state call it, so every path refuses the
// constraint before anything is written or executed. A rollback's target is
// not a whole schema and must not be held to it.
func ValidateConstraintTables(database *schemamodel.Database) error {
	if database == nil || len(database.Constraints) == 0 {
		return nil
	}
	resolved := schemamodel.Database{Tables: database.Tables, Constraints: slices.Clone(database.Constraints)}
	schemamodel.NormalizeTableScopedNames(&resolved)
	for _, constraint := range resolved.Constraints {
		if constraint.Table == "" ||
			slices.ContainsFunc(resolved.Tables, func(table schemamodel.Table) bool {
				return ConstraintBelongsToTable(constraint, table)
			}) {
			continue
		}
		return undeclaredConstraintTableError{name: constraint.Name, table: constraint.Table, foreignKey: IsForeignKeyConstraint(constraint)}
	}
	return nil
}

// undeclaredConstraintTableError is the refusal [ValidateConstraintTables]
// returns. Its text names the constraint and the table first, since the
// render and the comparison each put their own lead in front of it, and it
// unwraps to [ErrUndeclaredConstraintTable] for a caller that asks the class.
type undeclaredConstraintTableError struct {
	name, table string
	foreignKey  bool
}

func (e undeclaredConstraintTableError) Error() string {
	if e.foreignKey {
		return fmt.Sprintf("invalid foreign key: constraint %q has no owning table", e.name)
	}
	return fmt.Sprintf("constraint %q names table %q, which the schema does not declare; "+
		"a table is named as the schema declares it, letter case and schema included", e.name, e.table)
}

func (undeclaredConstraintTableError) Unwrap() error {
	return ErrUndeclaredConstraintTable
}
