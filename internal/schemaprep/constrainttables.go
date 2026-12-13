package schemaprep

import (
	"errors"
	"fmt"
	"slices"

	"ptah.run/core/schemamodel"
)

// ErrUndeclaredConstraintTable is the class of a constraint whose table names
// no table the schema declares.
var ErrUndeclaredConstraintTable = errors.New("constraint names an undeclared table")

// ValidateConstraintTables refuses the first constraint of database, in
// declaration order, whose table names no table database declares. The match
// is [ConstraintBelongsToTable] over the table-scoped names
// [schemamodel.NormalizeTableScopedNames] resolves, so a bare name settles on
// the one table it names and letter case and schema count: a YAML constraint
// naming ITEMS for items, or other.items for app.items, names no table. A
// constraint naming no table, and a foreign key, are left alone: the first is
// owned by its struct, and the foreign key validation refuses the second in
// its own words. database is not modified. The error wraps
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
		if constraint.Table == "" || IsForeignKeyConstraint(constraint) ||
			slices.ContainsFunc(resolved.Tables, func(table schemamodel.Table) bool {
				return ConstraintBelongsToTable(constraint, table)
			}) {
			continue
		}
		return undeclaredConstraintTableError{constraint: constraint.Name, table: constraint.Table}
	}
	return nil
}

// undeclaredConstraintTableError is the refusal [ValidateConstraintTables]
// returns. Its text names the constraint and the table first, since the
// render and the comparison each put their own lead in front of it, and it
// unwraps to [ErrUndeclaredConstraintTable] for a caller that asks the class.
type undeclaredConstraintTableError struct {
	constraint, table string
}

func (e undeclaredConstraintTableError) Error() string {
	return fmt.Sprintf("constraint %q names table %q, which the schema does not declare; "+
		"a table is named as the schema declares it, letter case and schema included", e.constraint, e.table)
}

func (undeclaredConstraintTableError) Unwrap() error {
	return ErrUndeclaredConstraintTable
}
