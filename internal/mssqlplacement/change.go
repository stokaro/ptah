package mssqlplacement

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/schemaext"
)

// ChangeKind identifies a declared placement that differs from the one a
// surviving table or index holds.
const ChangeKind schemaext.Kind = "ptah.run/mssql/placement-change"

// Change retains the placement an object holds and the placement a
// declaration states for it. A plan refuses it unless the common plan
// creates the object again, which stores it where the declaration says.
type Change struct {
	Before Placement `json:"before"`
	After  Placement `json:"after"`
}

// Kind returns the owned change identity.
func (*Change) Kind() schemaext.Kind { return ChangeKind }

// CloneChange returns independent operands. A nil receiver remains typed nil.
func (v *Change) CloneChange() schemaext.ChangeValue { return v.Copy() }

// Copy is [Change.CloneChange] without the interface. A nil receiver returns
// nil.
func (v *Change) Copy() *Change {
	if v == nil {
		return nil
	}
	return new(*v)
}

// Effect reports the cost of applying the change: moving a table or an index
// to another data space rebuilds it with every row.
func (*Change) Effect() schemaext.Effect {
	return schemaext.Effect{Impact: schemaext.Behavioral,
		Reason: "moving a table or an index to another data space rebuilds it with every row"}
}

// ValidateChange requires two valid placements that differ. Errors wrap
// schemaext.ErrInvalidValue.
func ValidateChange(v *Change) error {
	if v == nil {
		return fmt.Errorf("%w: nil SQL Server placement change", schemaext.ErrInvalidValue)
	}
	if err := v.Before.Validate(); err != nil {
		return err
	}
	if err := v.After.Validate(); err != nil {
		return err
	}
	if v.Before.Same(v.After) {
		return fmt.Errorf("%w: a SQL Server placement change requires two different placements", schemaext.ErrInvalidValue)
	}
	return nil
}

// Reverse returns the change that undoes v.
func (v *Change) Reverse() (*Change, error) {
	if err := ValidateChange(v); err != nil {
		return nil, err
	}
	return &Change{Before: v.After, After: v.Before}, nil
}

var changeShape = schemaext.ObjectShape{Name: "SQL Server placement change", Allowed: []string{"before", "after"}, Required: []string{"before", "after"}}

const changeDefinition = `{"type":"object","required":["before","after"],"additionalProperties":false,` +
	`"properties":{"before":` + wireDefinition + `,"after":` + wireDefinition + `}}`

func changeWireShape(data json.RawMessage) error {
	fields, err := schemaext.DecodeObject(data, changeShape)
	if err != nil {
		return err
	}
	for _, key := range []string{"before", "after"} {
		if err := shape(fields[key]); err != nil {
			return err
		}
	}
	return nil
}

// ChangeCodec returns the strict version-one change codec.
func ChangeCodec() schemaext.Codec {
	return schemaext.ModelCodec[*Change]{Prototype: &Change{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(changeDefinition), Shape: changeWireShape, Validate: ValidateChange, Clone: (*Change).Copy}.Codec()
}
