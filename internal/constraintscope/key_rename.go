package constraintscope

import (
	"fmt"
	"slices"

	"ptah.run/core/difftypes"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
)

// PrimaryKeyRename identifies a primary key that the plan renames in place.
func PrimaryKeyRename(add difftypes.ConstraintAdditionInfo) bool {
	return add.Type == "PRIMARY KEY" && add.RenamedFrom != "" && add.TableName != "" && len(add.Columns) > 0
}

// InSchema keeps the identity of a constraint name in a namespace shared by
// all tables in one schema, as on SQL Server.
func InSchema(id difftypes.ConstraintIdentity) difftypes.ConstraintIdentity {
	id.Table = ""
	return id
}

// OrderPrimaryKeyRenames returns additions with the in-place primary key
// renames ordered so each one frees a name before another takes it. The
// remaining additions keep their positions. A cycle needs a separate rename
// through a spare name.
func OrderPrimaryKeyRenames(additions difftypes.ConstraintAdditions, semantics identifier.Semantics) (difftypes.ConstraintAdditions, error) {
	var positions []int
	bySource := make(map[difftypes.ConstraintIdentity]int)
	for i, add := range additions {
		if PrimaryKeyRename(add) {
			positions = append(positions, i)
			bySource[InSchema(Identity(semantics, add.TableName, add.RenamedFrom))] = i
		}
	}
	if len(positions) < 2 {
		return additions, nil
	}

	const (
		visiting = 1
		placed   = 2
	)
	state := make(map[int]int, len(positions))
	order := make([]int, 0, len(positions))
	var place func(int) error
	place = func(i int) error {
		add := additions[i]
		switch state[i] {
		case placed:
			return nil
		case visiting:
			return fmt.Errorf("%w: SQL Server primary key rename %q to %q on table %q is part of a name cycle; rename one key to an unused name in a separate migration first",
				ptaherr.ErrInvalidSchemaDiff, add.RenamedFrom, add.Name, add.TableName)
		}
		state[i] = visiting
		if holder, exists := bySource[InSchema(Identity(semantics, add.TableName, add.Name))]; exists && holder != i {
			if err := place(holder); err != nil {
				return err
			}
		}
		state[i] = placed
		order = append(order, i)
		return nil
	}
	for _, i := range positions {
		if err := place(i); err != nil {
			return nil, err
		}
	}
	ordered := slices.Clone(additions)
	for i, position := range positions {
		ordered[position] = additions[order[i]]
	}
	return ordered, nil
}
