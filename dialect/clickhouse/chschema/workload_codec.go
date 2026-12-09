package chschema

import (
	_ "embed" // Embed the exact definition bound to workload entities.
	"encoding/json"
	"fmt"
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

// WorkloadEntityCoverage records knowledge of workload entities for one
// representation: the whole kind, and any entity that departs from it.
func WorkloadEntityCoverage(representation schemaext.Representation, knowledge schemaext.Knowledge, subjects []schemaext.SubjectCoverage) (schemaext.Coverage, error) {
	owned := make([]schemaext.OwnedCodec, 0, 2)
	for _, codec := range WorkloadEntityCodecs() {
		owned = append(owned, schemaext.OwnedCodec{Owner: Owner, Codec: codec})
	}
	registry, err := schemaext.NewRegistry(owned...)
	if err != nil {
		return schemaext.Coverage{}, err
	}
	for _, model := range registry.Definitions() {
		if model.Kind == WorkloadEntityKind && model.Representation == representation {
			return schemaext.NewCoverage(representation, []schemaext.KindCoverage{{Model: model, Knowledge: schemaext.GlobalKnowledge(knowledge)}}, subjects)
		}
	}
	return schemaext.Coverage{}, fmt.Errorf("%w: workload entity coverage requires a schema representation", schemaext.ErrInvalidValue)
}

// workloadEntityShape checks the entity's keys and its form's keys, and
// refuses an empty list, which the encoder never writes.
func workloadEntityShape(data json.RawMessage) error {
	fields, err := wireObject(data, "workload entity", []string{"resource", "workload"}, nil)
	if err != nil {
		return err
	}
	if resource, found := fields["resource"]; found {
		if _, err := wireObject(resource, "resource", []string{"clauses"}, []string{"clauses"}); err != nil {
			return err
		}
	}
	if workload, found := fields["workload"]; found {
		form, err := wireObject(workload, "workload", []string{"parent", "settings"}, nil)
		if err != nil {
			return err
		}
		if string(form["settings"]) == "[]" || string(form["parent"]) == `""` {
			return fmt.Errorf("%w: a ClickHouse workload omits an empty parent or settings list", schemaext.ErrInvalidValue)
		}
	}
	return nil
}
