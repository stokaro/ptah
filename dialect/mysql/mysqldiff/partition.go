package mysqldiff

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
)

// PartitionKind identifies a change to a surviving table's partitioning.
const PartitionKind schemaext.Kind = "ptah.run/mysql/table-partition-change"

// Partition retains the partitioning a table holds and the partitioning a
// declaration states for it. A nil side is a table that is not partitioned
// there; at least one side is set.
type Partition struct {
	Before *mysqlschema.ObservedPartition `json:"before,omitempty"`
	After  *mysqlschema.DesiredPartition  `json:"after,omitempty"`
}

// Kind returns the owned change identity.
func (*Partition) Kind() schemaext.Kind { return PartitionKind }

// CloneChange returns independent operands. A nil receiver remains typed nil.
func (v *Partition) CloneChange() schemaext.ChangeValue { return v.Copy() }

// Copy is [Partition.CloneChange] without the interface. A nil receiver
// returns nil.
func (v *Partition) Copy() *Partition {
	if v == nil {
		return nil
	}
	result := &Partition{}
	if v.Before != nil {
		result.Before = new(mysqlschema.ObservedPartition(mysqlschema.Partitioning(*v.Before).Copy()))
	}
	if v.After != nil {
		result.After = new(mysqlschema.DesiredPartition(mysqlschema.Partitioning(*v.After).Copy()))
	}
	return result
}

// ValidatePartition requires at least one operand, each valid in its
// representation. Invalid operands wrap schemaext.ErrInvalidValue.
func ValidatePartition(v *Partition) error {
	if v == nil || v.Before == nil && v.After == nil {
		return fmt.Errorf("%w: a MySQL partitioning change requires an operand", schemaext.ErrInvalidValue)
	}
	if v.Before != nil {
		if err := mysqlschema.ValidateObservedPartition(v.Before); err != nil {
			return err
		}
	}
	if v.After != nil {
		return mysqlschema.ValidateDesiredPartition(v.After)
	}
	return nil
}

var partitionChangeShape = schemaext.ObjectShape{Name: "MySQL partitioning change", Allowed: []string{"before", "after"}}

// PartitionCodec returns the partitioning change codec. Each operand takes
// the exact desired or observed wire form, checked by that model's codec.
// Every refusal is a [schemaext.InvalidModelError].
func PartitionCodec() schemaext.Codec {
	return schemaext.ModelCodec[*Partition]{
		Prototype: &Partition{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"operands":%s,"before":"the observed partitioning, omitted for a table that is not partitioned",`+
			`"after":"the desired partitioning, omitted for a table declared without one"}`, mysqlschema.PartitionWireDefinition())),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, partitionChangeShape)
			if err != nil {
				return err
			}
			for _, codec := range mysqlschema.PartitionCodecs() {
				key := "after"
				if codec.Representation == schemaext.Observed {
					key = "before"
				}
				if raw, found := fields[key]; found {
					if _, err := codec.Decode(raw); err != nil {
						return err
					}
				}
			}
			return nil
		},
		Validate: ValidatePartition,
		Clone:    (*Partition).Copy,
	}.Codec()
}
