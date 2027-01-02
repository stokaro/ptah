package pgtable

import (
	"context"

	"ptah.run/core/schemaext"
)

// ReverseChanges reconstructs inverse changes from captured operands and
// predicts their forward state. It performs no inspection. Missing operands,
// unsupported targets and cancellation discard the whole batch.
func (ExclusionService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return exclusionOwner.Reverse(ctx, request, reverseExclusion)
}

func reverseExclusion(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*ExclusionChange)
	if !ok {
		return schemaext.Reversal{}, exclusionModelError(schemaext.Change, "EXCLUDE reversal requires an exclusion change")
	}
	if err := ValidateExclusionChange(change); err != nil {
		return schemaext.Reversal{}, err
	}
	if err := ValidateExclusionRef(record.Subject); err != nil {
		return schemaext.Reversal{}, err
	}
	inverse := &ExclusionChange{CommentOnly: change.CommentOnly}
	projected := schemaext.ProjectedValue{Placement: schemaext.ObjectPlacement, Kind: ExclusionKind}
	if change.After != nil {
		inverse.Before = observeExclusion(change.After)
		projected.Value = inverse.Before.Clone()
	}
	if change.Before != nil {
		inverse.After = declareExclusion(change.Before)
	}
	if err := ValidateExclusionChange(inverse); err != nil {
		return schemaext.Reversal{}, err
	}
	strategy := "replace the exclusion constraint with its captured definition"
	var limitations []string
	switch {
	case change.CommentOnly:
		strategy = "restore the exclusion constraint comment"
	case change.Before == nil:
		strategy = "drop the created exclusion constraint"
	case change.After == nil:
		strategy = "recreate the dropped exclusion constraint"
	}
	if change.Before != nil && !change.CommentOnly {
		limitations = []string{"Rows written under the changed constraints can prevent restoration; the plan does not remove those rows."}
	}
	return schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: record.Subject, Value: inverse}, ForwardState: []schemaext.ProjectedValue{projected}, Strategy: strategy, Limitations: limitations}, nil
}
