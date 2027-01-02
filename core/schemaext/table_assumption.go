package schemaext

import (
	"fmt"
	"strings"
)

// TableAssumption is a condition the server's query optimizer takes as true of
// every row of a table: a ClickHouse `CONSTRAINT name ASSUME expression`. The
// server checks no row against it, neither one the table holds nor one an
// INSERT writes, so a condition that does not hold changes query results.
type TableAssumption struct {
	// Name is the constraint's name, unquoted. ClickHouse requires one, and
	// one table has one name for its CHECK and ASSUME constraints together.
	Name string `json:"name"`
	// Expression is what follows ASSUME, as written.
	Expression string `json:"expression"`
}

// AssumptionConstraint is the constraint type a source that lists the
// constraints of a table by type, a Go annotation or a YAML document, declares
// a [TableAssumption] with.
const AssumptionConstraint = "ASSUME"

// IsAssumptionConstraint reports whether a constraint type names a
// [TableAssumption], in any case and with surrounding white space.
func IsAssumptionConstraint(constraintType string) bool {
	return strings.EqualFold(strings.TrimSpace(constraintType), AssumptionConstraint)
}

// Validate refuses an assumption without a name or without an expression, and
// one whose text holds a NUL byte. Errors wrap [ErrInvalidValue].
func (a TableAssumption) Validate() error {
	switch {
	case strings.TrimSpace(a.Name) == "":
		return fmt.Errorf("%w: an ASSUME constraint needs a name", ErrInvalidValue)
	case strings.TrimSpace(a.Expression) == "":
		return fmt.Errorf("%w: ASSUME constraint %q needs a condition", ErrInvalidValue, a.Name)
	case strings.ContainsRune(a.Name+a.Expression, 0):
		return fmt.Errorf("%w: ASSUME constraint %q holds a NUL byte", ErrInvalidValue, a.Name)
	}
	return nil
}
