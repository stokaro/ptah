package sqlitetable

import (
	"context"
	"fmt"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
)

// ReversalService restores table options from the captured observations.
// Its zero value is safe for concurrent use.
type ReversalService struct{}

// ReverseChanges returns the inverse rebuilds in request order. Each rebuild
// starts with the options that the forward rebuild leaves on the table.
// Invalid operands, other targets and cancellation return no partial results.
func (ReversalService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return serviceOwner.Reverse(ctx, request, reverseOptions)
}

func reverseOptions(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*Change)
	if !ok || record.Subject.Kind != objectidentity.KindTable || record.Subject.Name.Empty() {
		return schemaext.Reversal{}, fmt.Errorf("%w: expected a SQLite table options change on a table", schemaext.ErrInvalidValue)
	}
	if err := ValidateChange(change); err != nil {
		return schemaext.Reversal{}, err
	}
	return schemaext.Reversal{
		Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: &Change{Before: &ObservedTable{Options: change.After.Options}, After: change.Before.Desired()}},
		ForwardState: []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: TableKind, Value: &ObservedTable{Options: change.After.Options}}},
		Strategy:     "rebuild the table with its original options",
	}, nil
}
