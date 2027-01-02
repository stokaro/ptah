package pgtable

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/schemaext"
	"ptah.run/internal/ownerservice"
)

// ExclusionService compares, converts and reverses exclusion state in batches.
// Its zero value is ready for concurrent use and does not access a database.
type ExclusionService struct{}

// ConvertFeatures preserves SQL, comments and dependencies across representations.
// Prediction fills default timing and drops source metadata and probe results.
// Invalid requests and cancellation return no partial batch or input mutation.
func (ExclusionService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return ownerservice.On("EXCLUDE", PersistenceTargets()...).Convert(ctx, request, convertExclusion)
}

func convertExclusion(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	switch p := value.(type) {
	case *DesiredExclusion:
		if from == schemaext.Desired {
			if err := ValidateDesiredExclusion(p); err != nil {
				return nil, err
			}
			return observeExclusion(p), nil
		}
	case *ObservedExclusion:
		if from == schemaext.Observed {
			if err := ValidateObservedExclusion(p); err != nil {
				return nil, err
			}
			return declareExclusion(p), nil
		}
	}
	return nil, exclusionModelError(from, fmt.Sprintf("unexpected EXCLUDE conversion value %T", value))
}

func observeExclusion(p *DesiredExclusion) *ObservedExclusion {
	result := ObservedExclusion(comparedExclusion(p))
	result.Dependencies = slices.Clone(p.Dependencies)
	if !result.Deferrable {
		result.Initially = ""
	} else if result.Initially == "" {
		result.Initially = "immediate"
	}
	return &result
}

func declareExclusion(p *ObservedExclusion) *DesiredExclusion {
	result := &DesiredExclusion{Exclusion: Exclusion(*p)}
	result.Dependencies = slices.Clone(p.Dependencies)
	return result
}
