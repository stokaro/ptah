package chcompare

import (
	"context"
	"fmt"
	"slices"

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
// comparison takes authority over an entity only where the declaration
// claims it:
//
//   - a declared entity is created, or replaced in place where it differs;
//   - an entity the declaration does not state is dropped only when it is a
//     workload below a declared workload, a child the declaration took out
//     of a hierarchy it states;
//   - every other entity the server holds, every resource and every workload
//     outside a declared hierarchy, is unmanaged and kept as it is.
//
// A declaration that states no entity therefore changes none, whatever the
// server holds. An entity the read could not describe, such as a CPU
// resource, is kept too, and a declaration of an entity whose state the read
// did not establish is undecided rather than planned.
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
// the server, and one drop for each workload the declaration took out of a
// hierarchy it states. It counts the entities it compares: the declared ones
// and the drops. An entity it keeps or leaves undecided is counted on neither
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
	claimed := claimedWorkloads(states)
	referenced := make(map[string]bool)
	for _, state := range states {
		if state.desired != nil {
			for _, name := range state.desired.References() {
				referenced[name] = true
			}
		}
	}
	held := func(name string) bool { return claimed(name) && !referenced[name] }
	for _, state := range states {
		if err := ctx.Err(); err != nil {
			return schemaext.ObjectComparisonResult{}, err
		}
		if err := compareWorkloadEntity(request, state, held, &result); err != nil {
			return schemaext.ObjectComparisonResult{}, err
		}
	}
	return result, nil
}

// compareWorkloadEntity compares one name. dropped reports whether an
// undeclared workload is one the declaration took out of a hierarchy it
// states and no declared entity still names. It refuses a declared entity on
// a target without [capability.WorkloadEntities].
func compareWorkloadEntity(request schemaext.ObjectComparisonRequest, state workloadEntityState, dropped func(string) bool,
	result *schemaext.ObjectComparisonResult,
) error {
	if state.desired != nil && !request.Capabilities.Has(capability.WorkloadEntities) {
		return schemavalidation.Result{Complete: true, Diagnostics: []schemavalidation.Diagnostic{{
			Code: schemavalidation.UnsupportedFeature, Kind: string(chschema.WorkloadEntityKind),
			Object: state.desiredRef.Name.Source, Feature: string(capability.WorkloadEntities),
			Message: fmt.Sprintf("ClickHouse %s %q cannot be declared on this server: ClickHouse holds workload entities "+
				"from 24.11 and this run plans for an earlier release; for a server on 24.11 or newer, name its version "+
				"with --server-version or plan against the server itself", state.desired.Noun(), state.desiredRef.Name.Source),
		}}}.Err(platform.ClickHouse)
	}
	switch {
	case state.desired == nil:
		if state.current.Workload == nil || !dropped(state.currentRef.Name.Source) {
			return nil
		}
		result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: state.currentRef, Value: &chdiff.WorkloadEntity{Before: state.current.Copy()}})
		result.Counts[0].Removed++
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

// claimedWorkloads reports whether a workload the server holds lies below a
// declared workload: some workload on its chain of parents, as the server
// holds them, is declared. The chain is followed at most once through each
// name, so a malformed read cannot loop.
func claimedWorkloads(states []workloadEntityState) func(string) bool {
	parents := make(map[string]string, len(states))
	declared := make(map[string]bool, len(states))
	for _, state := range states {
		if state.current != nil && state.current.Workload != nil {
			parents[state.currentRef.Name.Source] = state.current.Workload.Parent
		}
		if state.desired != nil && state.desired.Workload != nil {
			declared[state.desiredRef.Name.Source] = true
		}
	}
	return func(name string) bool {
		seen := map[string]bool{name: true}
		for parent := parents[name]; parent != "" && !seen[parent]; parent = parents[parent] {
			if declared[parent] {
				return true
			}
			seen[parent] = true
		}
		return false
	}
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
