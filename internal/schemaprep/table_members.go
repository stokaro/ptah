package schemaprep

import (
	"slices"

	"ptah.run/core/schemamodel"
)

// TableMembers indexes positions in the original slices. Callers that assign
// names can update a member in place without changing declaration order.
type TableMembers struct {
	fields             map[string][]int
	explicit, implicit map[string][]int
}

// IndexTableMembers groups fields by struct and constraints by their owner.
// Normalize explicit table names first, as for ConstraintBelongsToTable.
func IndexTableMembers(fields []schemamodel.Field, constraints []schemamodel.Constraint) TableMembers {
	m := TableMembers{fields: make(map[string][]int), explicit: make(map[string][]int), implicit: make(map[string][]int)}
	for i := range fields {
		owner := fields[i].StructName
		m.fields[owner] = append(m.fields[owner], i)
	}
	for i := range constraints {
		c := &constraints[i]
		if c.Table != "" {
			m.explicit[c.Table] = append(m.explicit[c.Table], i)
		} else {
			m.implicit[c.StructName] = append(m.implicit[c.StructName], i)
		}
	}
	return m
}

// Fields returns the field positions of table in declaration order.
func (m TableMembers) Fields(table schemamodel.Table) []int { return m.fields[table.StructName] }

// Constraints returns the positions of constraints that belong to table.
func (m TableMembers) Constraints(table schemamodel.Table) []int {
	a, b := m.explicit[table.QualifiedName()], m.implicit[table.StructName]
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	positions := slices.Concat(a, b)
	slices.Sort(positions)
	return positions
}

// CheckInputs selects the columns and constraints used to assign CHECK names.
// Pass the same slices used to build the index.
func (m TableMembers) CheckInputs(table schemamodel.Table, fields []schemamodel.Field, constraints []schemamodel.Constraint) ([]schemamodel.Field, []schemamodel.Constraint) {
	return selectMembers(fields, m.Fields(table)), selectMembers(constraints, m.Constraints(table))
}

func selectMembers[T any](items []T, positions []int) []T {
	selected := make([]T, len(positions))
	for i, pos := range positions {
		selected[i] = items[pos]
	}
	return selected
}
