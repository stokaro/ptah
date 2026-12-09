package chdiff

import (
	"encoding/json"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// WorkloadEntityKind identifies a change to one ClickHouse workload entity.
const WorkloadEntityKind schemaext.Kind = "ptah.run/clickhouse/workload-entity-change"

// WorkloadEntity captures one workload entity's transition. A nil Before
// creates the entity and a nil After drops it; both together replace it in
// place with CREATE OR REPLACE, which keeps its name and every entity that
// refers to it. The entity's name is the change's subject.
type WorkloadEntity struct {
	Before *chschema.ObservedWorkloadEntity `json:"before"`
	After  *chschema.DesiredWorkloadEntity  `json:"after"`
}

// Kind returns the owned change identity.
func (*WorkloadEntity) Kind() schemaext.Kind { return WorkloadEntityKind }

// Effect reports the entity's lifecycle. An entity holds no data: creating,
// replacing or dropping one changes how the server schedules the queries,
// merges and mutations that run in its workloads.
func (v *WorkloadEntity) Effect() schemaext.Effect {
	switch {
	case v == nil:
		return schemaext.Effect{}
	case v.Before == nil:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "creating a workload entity changes how the server schedules queries; it deletes no data"}
	case v.After == nil:
		return schemaext.Effect{Impact: schemaext.Behavioral,
			Reason: "dropping a workload entity removes a scheduling limit; a query that names a dropped workload is refused or runs unscheduled; it deletes no data"}
	default:
		return schemaext.Effect{Impact: schemaext.Behavioral, Reason: "replacing a workload entity changes how the server schedules queries; it deletes no data"}
	}
}

// RemovesState reports a drop.
func (v *WorkloadEntity) RemovesState() bool { return v != nil && v.Before != nil && v.After == nil }

// CloneChange returns independent operands. A nil receiver remains typed nil.
func (v *WorkloadEntity) CloneChange() schemaext.ChangeValue { return v.Copy() }

// Copy is [WorkloadEntity.CloneChange] without the interface. A nil receiver
// returns nil.
func (v *WorkloadEntity) Copy() *WorkloadEntity {
	if v == nil {
		return nil
	}
	return &WorkloadEntity{Before: v.Before.Copy(), After: v.After.Copy()}
}

// String describes the transition, such as `none -> WORKLOAD`, with `none`
// for an absent entity.
func (v *WorkloadEntity) String() string {
	before, after := "none", "none"
	if v != nil && v.Before != nil {
		before = v.Before.Noun()
	}
	if v != nil && v.After != nil {
		after = v.After.Noun()
	}
	return before + " -> " + after
}

// ValidateWorkloadEntity requires at least one operand, validates each
// present one, and requires both to be of one form: the server cannot turn a
// resource into a workload in place. Invalid changes wrap
// schemaext.ErrInvalidValue.
func ValidateWorkloadEntity(v *WorkloadEntity) error {
	if v == nil || v.Before == nil && v.After == nil {
		return fmt.Errorf("%w: a ClickHouse workload entity change requires an entity on at least one side", schemaext.ErrInvalidValue)
	}
	if v.Before != nil {
		if err := chschema.ValidateObservedWorkloadEntity(v.Before); err != nil {
			return err
		}
	}
	if v.After != nil {
		if err := chschema.ValidateDesiredWorkloadEntity(v.After); err != nil {
			return err
		}
	}
	if v.Before != nil && v.After != nil && v.Before.Noun() != v.After.Noun() {
		return fmt.Errorf("%w: a ClickHouse %s cannot become a %s in place", schemaext.ErrInvalidValue, v.Before.Noun(), v.After.Noun())
	}
	return nil
}

var workloadChangeShape = schemaext.ObjectShape{Name: "ClickHouse workload entity change",
	Allowed: []string{"before", "after"}, Required: []string{"before", "after"}, Nullable: []string{"before", "after"}}

// WorkloadEntityCodecs returns the versioned workload entity change codec.
// Each operand takes the strict wire form of its representation, checked by
// that model's codec, and null where the entity is absent. Every refusal is
// a [schemaext.InvalidModelError].
func WorkloadEntityCodecs() []schemaext.Codec {
	return []schemaext.Codec{schemaext.ModelCodec[*WorkloadEntity]{
		Prototype: &WorkloadEntity{}, Representation: schemaext.Change, Version: 1,
		Definition: json.RawMessage(fmt.Sprintf(`{"operands":%s,`+
			`"before":"observed workload entity, or null for an entity that does not exist yet",`+
			`"after":"desired workload entity, or null for an entity the change drops",`+
			`"constraint":"at least one side is non-null, and both sides are of one form"}`, chschema.WorkloadEntityWireDefinition())),
		Shape: func(data json.RawMessage) error {
			fields, err := schemaext.DecodeObject(data, workloadChangeShape)
			if err != nil {
				return err
			}
			for _, codec := range chschema.WorkloadEntityCodecs() {
				key := "after"
				if codec.Representation == schemaext.Observed {
					key = "before"
				}
				if string(fields[key]) == "null" {
					continue
				}
				if _, err := codec.Decode(fields[key]); err != nil {
					return err
				}
			}
			return nil
		},
		Validate: ValidateWorkloadEntity,
		Clone:    (*WorkloadEntity).Copy,
	}.Codec()}
}
