package pgtable

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/objectidentity"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/facetindex"
	"ptah.run/internal/ownerservice"
)

// PersistenceService converts, compares and reverses PostgreSQL table
// persistence through data contracts. Its zero value is concurrent-safe and
// performs no database access.
type PersistenceService struct{}

var persistenceOwner = ownerservice.On("PostgreSQL table persistence", PersistenceTargets()...)

// ConvertFeatures projects declarations as observations or captures observations
// as declarations. It preserves order and leaves inputs unchanged. Invalid
// values, unknown targets and cancellation return no partial result. This
// changes the representation only; it does not establish engine support or
// report a database observation.
func (PersistenceService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return persistenceOwner.Convert(ctx, request, convertPersistence)
}

func convertPersistence(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	switch p := value.(type) {
	case *DesiredPersistence:
		if from == schemaext.Desired {
			if err := ValidateDesiredPersistence(p); err != nil {
				return nil, err
			}
			return new(ObservedPersistence(*p)), nil
		}
	case *ObservedPersistence:
		if from == schemaext.Observed {
			if err := ValidateObservedPersistence(p); err != nil {
				return nil, err
			}
			return new(DesiredPersistence(*p)), nil
		}
	}
	return nil, fmt.Errorf("%w: unexpected %s table persistence value %T", schemaext.ErrInvalidValue, from, value)
}

// CompareFacets compares persistence on tables present on both sides. Complete
// coverage interprets an absent facet as server defaults. An undeclared source
// leaves persistence unmanaged; explicit knowledge limits remain undecided.
// Cancellation and invalid input return a zero result without mutation.
func (PersistenceService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if err := persistenceOwner.Check(ctx, request.Target, "comparison"); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{PersistenceKind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported table persistence comparison kinds", schemaext.ErrInvalidValue)
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	indexed := facetindex.New(request)
	for _, owner := range request.Owners {
		if err := ctx.Err(); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if !HoldsPersistence(owner.Subject) {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: table persistence requires a table, not %s", schemaext.ErrInvalidValue, owner.Subject)
		}
		change, reason, err := comparePersistence(indexed, owner)
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if change != nil {
			result.Changes = append(result.Changes, schemaext.FacetChange{Kind: PersistenceKind, Change: schemaext.ChangeRecord{Subject: owner.Subject, Value: change}})
		}
		if reason != "" {
			result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: PersistenceKind, Subject: owner.Subject, Reason: reason})
		}
	}
	return completedPersistence(ctx, result)
}
func comparePersistence(request facetindex.Comparison, owner schemaext.ParentState) (*PersistenceChange, string, error) {
	desired, _, err := schemaext.FacetAs[*DesiredPersistence](request.DesiredValues(owner.Subject), PersistenceKind)
	if err != nil {
		return nil, "", err
	}
	current, _, err := schemaext.FacetAs[*ObservedPersistence](request.CurrentValues(owner.Subject), PersistenceKind)
	if err != nil {
		return nil, "", err
	}
	if desired != nil {
		if err := ValidateDesiredPersistence(desired); err != nil {
			return nil, "", err
		}
	}
	if current != nil {
		if err := ValidateObservedPersistence(current); err != nil {
			return nil, "", err
		}
	}
	if !SupportsPersistence(request.Target) {
		return nil, "", nil
	}
	if !owner.Desired || !owner.Current || !request.Includes(PersistenceKind, owner.Subject) {
		return nil, "", nil
	}
	if reason := persistenceKnowledgeLimit(request, owner.Subject, desired); reason != "" {
		return nil, reason, nil
	}
	if desired == nil && !describesPersistence(request.Desired.Coverage, owner.Subject) {
		return nil, "", nil
	}
	if current == nil && !describesPersistence(request.Current.Coverage, owner.Subject) {
		return nil, "the current source does not describe table persistence", nil
	}
	if equalPersistence(desired, current) {
		return nil, "", nil
	}
	return (&PersistenceChange{Before: current, After: desired}).Copy(), "", nil
}

func describesPersistence(coverage schemaext.Coverage, subject objectidentity.ID) bool {
	switch coverage.Lookup(PersistenceKind, subject).State {
	case schemaext.Complete, schemaext.Absent, schemaext.Defaulted:
		return true
	default:
		return false
	}
}

// ReverseChanges swaps each change's operands and predicts the forward state.
// It preserves order and inputs; errors and cancellation return no partial batch.
func (PersistenceService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if !SupportsPersistence(request.Target) {
		return nil, fmt.Errorf("%w: UNLOGGED changes require PostgreSQL", ptaherr.ErrUnsupportedDialect)
	}
	return persistenceOwner.Reverse(ctx, request, func(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
		change, ok := record.Value.(*PersistenceChange)
		if !ok || !HoldsPersistence(record.Subject) {
			return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a persistence change on a table", schemaext.ErrInvalidValue)
		}
		inverse, err := change.Reverse()
		if err != nil {
			return schemaext.Reversal{}, err
		}
		reversal := schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: record.Subject, Value: inverse}, Strategy: "restore the observed table persistence",
			ForwardState: []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: PersistenceKind}}}
		if inverse.Before != nil {
			reversal.ForwardState[0].Value = inverse.Before.Clone()
		}
		return reversal, nil
	})
}

func persistenceKnowledgeLimit(request facetindex.Comparison, subject objectidentity.ID, desired *DesiredPersistence) string {
	for i, coverage := range []schemaext.Coverage{request.Desired.Coverage, request.Current.Coverage} {
		knowledge := coverage.Lookup(PersistenceKind, subject)
		if i == 0 && desired != nil && knowledge.State == schemaext.Uninspected {
			continue
		}
		explicit := !coverage.SelectKinds([]schemaext.Kind{PersistenceKind}).IsZero()
		if explicit && (knowledge.State == schemaext.Uninspected || knowledge.State == schemaext.Unrepresentable) {
			if knowledge.Reason != "" {
				return knowledge.Reason
			}
			return "table persistence is not fully described"
		}
	}
	return ""
}

func equalPersistence(desired *DesiredPersistence, current *ObservedPersistence) bool {
	return persistenceDesiredUnlogged(desired) == persistenceObservedUnlogged(current)
}

// A cancellation at the reply boundary discards the complete batch too.
func completedPersistence[T any](ctx context.Context, result T) (T, error) {
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	return result, nil
}

func persistenceDesiredUnlogged(value *DesiredPersistence) bool {
	return value != nil && value.Unlogged
}
func persistenceObservedUnlogged(value *ObservedPersistence) bool {
	return value != nil && value.Unlogged
}
