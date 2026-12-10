package chcompare

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemavalidation"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

// WorkloadEntityService compares ClickHouse workload entities, resources and
// workloads, by name. Its zero value is ready for concurrent use without
// database access.
//
// An entity belongs to the server and schedules every database on it, so a
// comparison manages an entity only where the declaration states it by name.
// A workload's place in a hierarchy gives the declaration no authority over
// it:
//
//   - a declared entity is created, or replaced in place where it differs;
//   - every entity the server holds that the declaration does not state, a
//     workload below a declared workload included, is unmanaged: it is kept
//     as it is and reported in [schemaext.ObjectComparisonResult.Unmanaged].
//
// A comparison therefore never drops an entity; a migration removes one with
// DROP WORKLOAD or DROP RESOURCE. A declaration that states no entity changes
// none, whatever the server holds. An entity the read could not describe,
// such as a CPU resource, is kept and not reported, since the read holds no
// object for it, and a declaration of an entity whose state the read did not
// establish is undecided rather than planned.
//
// A target without [capability.WorkloadEntities], such as a ClickHouse server
// before 24.11, refuses every declared entity by name with a
// [schemavalidation.RefusalError] that matches [ptaherr.ErrUnsupportedFeature]:
// planning nothing would report a synced server that ignores the declaration.
// The zero capability set holds no key, so a request that names no
// capabilities refuses a declared entity too.
type WorkloadEntityService struct{}

type workloadEntityState struct {
	desiredRef, currentRef objectidentity.ID
	desired                *chschema.DesiredWorkloadEntity
	current                *chschema.ObservedWorkloadEntity
}

// CompareObjects returns one change for each declared entity that differs from
// the server, and one unmanaged report for each entity the server holds and
// the declaration does not state. It counts the declared entities it
// compares. An entity it keeps or leaves undecided is counted on neither
// side. Inputs remain unchanged.
func (WorkloadEntityService) CompareObjects(ctx context.Context, request schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	if ctx == nil {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: workload entity comparison requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	if request.Target != platform.ClickHouse {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: ClickHouse workload entity comparison on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{chschema.WorkloadEntityKind}) {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: unsupported ClickHouse workload entity comparison kinds", schemaext.ErrInvalidValue)
	}
	states, err := workloadEntityStates(request)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	result := schemaext.ObjectComparisonResult{Complete: true, Desired: schemaext.ObjectState{Objects: request.Desired.Objects, Coverage: request.Desired.Coverage},
		Counts: []schemaext.ObjectCount{{Kind: chdiff.WorkloadEntityKind}}}
	for _, state := range states {
		if err := ctx.Err(); err != nil {
			return schemaext.ObjectComparisonResult{}, err
		}
		if err := compareWorkloadEntity(request, state, &result); err != nil {
			return schemaext.ObjectComparisonResult{}, err
		}
	}
	return result, nil
}

// compareWorkloadEntity compares one name. It refuses a declared entity on a
// target without [capability.WorkloadEntities].
func compareWorkloadEntity(request schemaext.ObjectComparisonRequest, state workloadEntityState, result *schemaext.ObjectComparisonResult) error {
	if state.desired != nil && !request.Capabilities.Has(capability.WorkloadEntities) {
		return schemavalidation.Result{Complete: true, Diagnostics: []schemavalidation.Diagnostic{{
			Code: schemavalidation.UnsupportedFeature, Kind: string(chschema.WorkloadEntityKind),
			Object: state.desiredRef.Name.Source, Feature: string(capability.WorkloadEntities),
			Message: fmt.Sprintf("ClickHouse %s %q cannot be declared on this server: workload entities need ClickHouse 24.11 "+
				"or later, and the capabilities this run plans with lack %s", state.desired.Noun(), state.desiredRef.Name.Source,
				capability.WorkloadEntities),
		}}}.Err(platform.ClickHouse)
	}
	switch {
	case state.desired == nil:
		result.Unmanaged = append(result.Unmanaged, unmanagedWorkloadEntity(state.currentRef, state.current))
	case state.current == nil:
		knowledge := request.Current.Coverage.Lookup(chschema.WorkloadEntityKind, state.desiredRef)
		if unknownKnowledge(knowledge) {
			undecidedWorkloadEntity(result, state.desiredRef, "the server's workload entity of this name, or its absence, was not established: "+knowledge.Reason)
			return nil
		}
		result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: state.desiredRef, Value: &chdiff.WorkloadEntity{After: state.desired.Copy()}})
		result.Counts[0].Added++
	default:
		result.Counts[0].Matched++
		if state.desired.Noun() != state.current.Noun() {
			undecidedWorkloadEntity(result, state.desiredRef, fmt.Sprintf(
				"the declaration states a %s and the server holds a %s of this name, and the server cannot replace one with the other in place; drop the %s first",
				state.desired.Noun(), state.current.Noun(), state.current.Noun()))
			return nil
		}
		if state.desired.Same(state.current.WorkloadEntity) {
			return nil
		}
		result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: state.desiredRef,
			Value: &chdiff.WorkloadEntity{Before: state.current.Copy(), After: state.desired.Copy()}})
	}
	return nil
}

// unmanagedWorkloadEntity reports an entity the server holds and the
// declaration does not state. Whatever its parent, declared or not, the plan
// keeps it, and the reason says how to remove it.
func unmanagedWorkloadEntity(ref objectidentity.ID, entity *chschema.ObservedWorkloadEntity) schemaext.UnmanagedObject {
	noun := entity.Noun()
	return schemaext.UnmanagedObject{Subject: ref, Label: "ClickHouse " + strings.ToLower(noun),
		Reason: "the schema does not declare it, so nothing is planned for it; DROP " + noun + " in a migration removes it"}
}

// workloadEntityStates pairs the declared and the current entities by name, in
// name order.
func workloadEntityStates(request schemaext.ObjectComparisonRequest) ([]workloadEntityState, error) {
	byName := make(map[string]*workloadEntityState)
	var order []string
	state := func(ref objectidentity.ID) *workloadEntityState {
		key := ref.Name.Normalized
		if found, ok := byName[key]; ok {
			return found
		}
		byName[key] = &workloadEntityState{}
		order = append(order, key)
		return byName[key]
	}
	desired, err := request.Desired.Objects.All()
	if err != nil {
		return nil, err
	}
	for _, object := range desired {
		value, ok := object.Value.(*chschema.DesiredWorkloadEntity)
		if !ok {
			return nil, fmt.Errorf("%w: a desired ClickHouse workload entity is %T", schemaext.ErrInvalidValue, object.Value)
		}
		if err := chschema.ValidateWorkloadEntityRef(object.Ref); err != nil {
			return nil, err
		}
		entry := state(object.Ref)
		entry.desiredRef, entry.desired = object.Ref, value
	}
	current, err := request.Current.Objects.All()
	if err != nil {
		return nil, err
	}
	for _, object := range current {
		value, ok := object.Value.(*chschema.ObservedWorkloadEntity)
		if !ok {
			return nil, fmt.Errorf("%w: a current ClickHouse workload entity is %T", schemaext.ErrInvalidValue, object.Value)
		}
		if err := chschema.ValidateWorkloadEntityRef(object.Ref); err != nil {
			return nil, err
		}
		entry := state(object.Ref)
		entry.currentRef, entry.current = object.Ref, value
	}
	slices.Sort(order)
	states := make([]workloadEntityState, len(order))
	for i, key := range order {
		states[i] = *byName[key]
	}
	return states, nil
}

func undecidedWorkloadEntity(result *schemaext.ObjectComparisonResult, subject objectidentity.ID, reason string) {
	result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: chschema.WorkloadEntityKind, Subject: subject, Reason: reason})
}
