// Package planrefusal declares the refusals a planner raises that a plan's
// machine-readable report names by a code.
//
// A planner sits below the command that reports its answer, and a report never
// reads a reason from message text, so the type carries the reason up the error
// chain. internal/atlasschema turns each type here into a refusal code. Each one
// keeps the error it wraps, so the message, the exit code and what errors.Is finds
// are the same with it and without it.
//
// A refusal code promises a caller that the target was read and that nothing
// reached it. Raise these only from a planner, or from the plan computation
// around the comparison it runs first, which both run after the read and before
// any statement is sent.
package planrefusal

// ViewOption is one security option, or a MySQL or MariaDB view's SQL SECURITY
// mode, that a plan would take from a view.
type ViewOption struct {
	// View is the view, as the schema spells it.
	View string `json:"view"`
	// Option is the option's name, or sql_security for the mode.
	Option string `json:"option"`
}

// LostViewSecurityError is the refusal of a plan that would take a security
// option, or SQL SECURITY INVOKER, from a view because the declaration does not
// state it.
type LostViewSecurityError struct {
	// Options are the options the plan would take, in the order the comparison
	// lists the views, and each view's options in name order.
	Options []ViewOption
	// Err is the refusal as the command reports it.
	Err error
}

// Error returns the message of the wrapped refusal.
func (e *LostViewSecurityError) Error() string { return e.Err.Error() }

// Unwrap returns the wrapped refusal.
func (e *LostViewSecurityError) Unwrap() error { return e.Err }

// ViewDefiner is one view a plan would replace as another account than the one
// the view runs as.
type ViewDefiner struct {
	// View is the view, as the schema spells it.
	View string `json:"view"`
	// Definer is the account the view runs as, as the catalog spells it, or
	// empty where the read did not record it.
	Definer string `json:"definer"`
	// Account is the account the plan's read ran as, which the replacement
	// makes the view's definer, or empty where the read did not record it.
	Account string `json:"account"`
}

// ViewDefinerError is the refusal of a plan that would replace a view running
// with its definer's privileges and make another account its definer, or that
// cannot tell whether it would because the read did not record one of them.
type ViewDefinerError struct {
	// Views are the views the plan would replace, in the order the comparison
	// lists them.
	Views []ViewDefiner
	// Err is the refusal as the command reports it.
	Err error
}

// Error returns the message of the wrapped refusal.
func (e *ViewDefinerError) Error() string { return e.Err.Error() }

// Unwrap returns the wrapped refusal.
func (e *ViewDefinerError) Unwrap() error { return e.Err }

// DependentObjectError is the refusal of a plan that drops an object something
// else depends on, where a drop would stop on the dependent or take it with
// nothing to create it again.
type DependentObjectError struct {
	// Err is the refusal as the command reports it, naming both objects.
	Err error
}

// Error returns the message of the wrapped refusal.
func (e *DependentObjectError) Error() string { return e.Err.Error() }

// Unwrap returns the wrapped refusal.
func (e *DependentObjectError) Unwrap() error { return e.Err }

// DeclarationError is the refusal of a declaration by the comparison a plan
// starts with: a check of what the schema states completed and found that this
// target cannot host it or plan it.
//
// The errors it wraps are raised on other paths too, and `schema diff` raises
// them over two documents with no target at all. So the plan computation sets
// this type at its comparison, and a report reads this type rather than the ones
// under it.
type DeclarationError struct {
	// Err is the refusal as the command reports it, naming what the schema
	// states.
	Err error
}

// Error returns the message of the wrapped refusal.
func (e *DeclarationError) Error() string { return e.Err.Error() }

// Unwrap returns the wrapped refusal.
func (e *DeclarationError) Unwrap() error { return e.Err }

// GeneratedKind is one generated column whose kind a plan would have to
// change in place.
type GeneratedKind struct {
	// Table is the column's table, as the comparison names it.
	Table string `json:"table"`
	// Column is the column, as the schema spells it.
	Column string `json:"column"`
	// HeldKind is the kind the database holds: STORED, VIRTUAL or plain.
	HeldKind string `json:"held_kind"`
	// DeclaredKind is the kind the schema declares: STORED, VIRTUAL or plain.
	DeclaredKind string `json:"declared_kind"`
}

// GeneratedKindError is the refusal of a plan that would change the kind of a
// generated column the database holds, which no statement does in place.
type GeneratedKindError struct {
	// Columns are the columns whose kinds differ, in the order the comparison
	// lists the tables and each table's columns.
	Columns []GeneratedKind
	// Err is the refusal as the command reports it, naming every column.
	Err error
}

// Error returns the message of the wrapped refusal.
func (e *GeneratedKindError) Error() string { return e.Err.Error() }

// Unwrap returns the wrapped refusal.
func (e *GeneratedKindError) Unwrap() error { return e.Err }

// RoundedValue is one column a plan would convert to a type that keeps fewer
// digits after the point while the table holds values the conversion changes.
type RoundedValue struct {
	// Table is the column's table, as the comparison names it.
	Table string `json:"table"`
	// Column is the column, as the schema spells it.
	Column string `json:"column"`
	// HeldType is the type the database holds.
	HeldType string `json:"held_type"`
	// DeclaredType is the type the schema declares.
	DeclaredType string `json:"declared_type"`
	// CodePageConversion identifies a collation change that can alter stored
	// characters even when the SQL type stays the same.
	CodePageConversion bool `json:"code_page_conversion,omitempty"`
	// Rows is how many rows hold a value the conversion would change.
	Rows int64 `json:"rows"`
	// Unconvertible is the server's error where it cannot convert a value the
	// column holds to the declared type at all, and empty otherwise; Rows is
	// then zero, as the server counts no row.
	Unconvertible string `json:"unconvertible,omitempty"`
	// Unread is true where Ptah cannot read the column's values at all, on the
	// engine of an executable provider, which no descriptor states a condition
	// for; Rows is then zero, as nothing counted them.
	Unread bool `json:"unread,omitempty"`
}

// RoundedValuesError is the refusal of a plan that would convert a column to a
// type that keeps less of a value: a decimal with a lower scale or under an
// integer, a temporal type with a lower fractional-second precision, a number
// under a floating-point type with fewer significant digits, a floating-point
// number under a decimal or an integer, a timestamp under a date, or an array
// of any of these, while the table holds a value the new
// type has no room for. The server rounds or cuts each such value without an
// error, so the refusal is raised before any statement runs. A value the new
// type cannot hold at all is refused the same way, with the server's error.
// It also refuses a temporal conversion that removes a time zone or offset
// while the column holds any non-NULL value, with that loss named explicitly.
type RoundedValuesError struct {
	// Columns are the columns whose values would change, in the order the
	// comparison lists the tables and each table's columns.
	Columns []RoundedValue
	// Err is the refusal as the command reports it, naming every column.
	Err error
}

// Error returns the message of the wrapped refusal.
func (e *RoundedValuesError) Error() string { return e.Err.Error() }

// Unwrap returns the wrapped refusal.
func (e *RoundedValuesError) Unwrap() error { return e.Err }
