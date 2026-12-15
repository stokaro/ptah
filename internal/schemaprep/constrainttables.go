package schemaprep

import (
	"errors"
	"fmt"
	"slices"

	"ptah.run/core/schemamodel"
	"ptah.run/internal/tablelookup"
	"ptah.run/internal/tableref"
)

// BindQualifiedConstraintTables resolves qualified owner names to their
// declarations. A bare table belongs to defaultSchema. Exact case still
// matters, and an explicitly qualified declaration takes precedence. The
// input is shared with other targets, so a change copies the constraint slice.
func BindQualifiedConstraintTables(database *schemamodel.Database, defaultSchema string) *schemamodel.Database {
	if database == nil {
		return nil
	}
	scope := tablelookup.Scope{DefaultSchema: defaultSchema}
	bound := *database
	changed := false
	for i, constraint := range database.Constraints {
		ref, ok := tableref.Parse(constraint.Table)
		if !ok || !ref.Qualified {
			continue
		}
		owner := tablelookup.ResolveReference(database.Tables, schemamodel.Table{}, constraint.Table, scope)
		if owner == constraint.Table {
			continue
		}
		if !changed {
			bound.Constraints = slices.Clone(database.Constraints)
			changed = true
		}
		bound.Constraints[i].Table = owner
	}
	if !changed {
		return database
	}
	return &bound
}

// PrepareConstraintTables binds qualified owners and validates the whole
// declaration before a selector can discard a constraint with no owner.
func PrepareConstraintTables(database *schemamodel.Database, defaultSchema string) (*schemamodel.Database, error) {
	bound := BindQualifiedConstraintTables(database, defaultSchema)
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
