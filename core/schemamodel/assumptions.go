package schemamodel

import (
	"slices"

	"ptah.run/core/schemaext"
)

// settleAssumptions moves each constraint declared with the type
// [schemaext.AssumptionConstraint] onto the table it names, as one of its
// [Table.Assumptions]: a Go annotation and a YAML document list it among the
// table's constraints, and no common constraint stands for it. A constraint of
// a table r does not declare stays, since another source of a merge may
// declare that table; the render refuses one that never finds its table. A
// declaration the table holds already, as a second finalization finds, adds
// nothing.
func settleAssumptions(r *Database) {
	r.Constraints = slices.DeleteFunc(r.Constraints, func(constraint Constraint) bool {
		if !schemaext.IsAssumptionConstraint(constraint.Type) {
			return false
		}
		table := resolveTableReference(r.Tables, constraint.StructName, constraint.Table)
		if table == nil {
			return false
		}
		declared := schemaext.TableAssumption{Name: constraint.Name, Expression: constraint.CheckExpression}
		if !slices.Contains(table.Assumptions, declared) {
			table.Assumptions = append(slices.Clip(table.Assumptions), declared)
		}
		return true
	})
}
