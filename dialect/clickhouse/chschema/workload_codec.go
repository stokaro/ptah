package chschema

import (
	_ "embed" // Embed the exact definition bound to workload entities.
	"encoding/json"
	"slices"

	"ptah.run/core/schemaext"
)

//go:embed workload-codecs.json
var workloadDefinition []byte

// WorkloadEntityWireDefinition returns an independent description of both
// workload entity models.
func WorkloadEntityWireDefinition() json.RawMessage { return slices.Clone(workloadDefinition) }

// WorkloadEntityCodecs returns strict versioned codecs for desired and
// observed workload entities, in that order. Both order the clauses and the
// settings, so equal entities encode to the same bytes. Every refusal is a
// [schemaext.InvalidModelError]. Registration understands the model but grants
// no target or server support.
func WorkloadEntityCodecs() []schemaext.Codec {
	return []schemaext.Codec{
		schemaext.ModelCodec[*DesiredWorkloadEntity]{
			Prototype: &DesiredWorkloadEntity{}, Representation: schemaext.Desired, Version: 1, Definition: WorkloadEntityWireDefinition(),
			Shape: workloadEntityShape, Validate: ValidateDesiredWorkloadEntity,
			Canonical: func(v *DesiredWorkloadEntity) *DesiredWorkloadEntity {
				return &DesiredWorkloadEntity{WorkloadEntity: v.canonical()}
			},
		}.Codec(),
		schemaext.ModelCodec[*ObservedWorkloadEntity]{
			Prototype: &ObservedWorkloadEntity{}, Representation: schemaext.Observed, Version: 1, Definition: WorkloadEntityWireDefinition(),
			Shape: workloadEntityShape, Validate: ValidateObservedWorkloadEntity,
			Canonical: func(v *ObservedWorkloadEntity) *ObservedWorkloadEntity {
				return &ObservedWorkloadEntity{WorkloadEntity: v.canonical()}
			},
		}.Codec(),
	}
}

var workloadEntityCoverageSource = schemaext.OwnedCoverageSource(Owner, WorkloadEntityCodecs)

// WorkloadEntityCoverage records knowledge of workload entities for one
// representation: the whole kind, and any entity that departs from it.
func WorkloadEntityCoverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	return workloadEntityCoverageSource(WorkloadEntityKind, representation, knowledge, subjects)
}

// workloadEntityShape checks the entity's keys and its form's keys, and
// refuses an empty parent or settings list, which the encoder never writes.
func workloadEntityShape(data json.RawMessage) error {
	fields, err := schemaext.DecodeObject(data, schemaext.ObjectShape{Name: "ClickHouse workload entity", Allowed: []string{"resource", "workload"}})
	if err != nil {
		return err
	}
	if resource, found := fields["resource"]; found {
		clauses := []string{"clauses"}
		if _, err := schemaext.DecodeObject(resource, schemaext.ObjectShape{Name: "ClickHouse resource", Allowed: clauses, Required: clauses}); err != nil {
			return err
		}
	}
	if workload, found := fields["workload"]; found {
		settings := []string{"parent", "settings"}
		if _, err := schemaext.DecodeObject(workload, schemaext.ObjectShape{Name: "ClickHouse workload", Allowed: settings, NonEmpty: settings}); err != nil {
			return err
		}
	}
	return nil
}
