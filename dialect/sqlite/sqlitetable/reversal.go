package sqlitetable

import (
	"context"
	"fmt"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
)

// ReversalService restores table options from the captured observations.
// Its zero value is safe for concurrent use.
type ReversalService struct{}

// ReverseChanges returns the inverse rebuilds in request order. Each rebuild
// starts with the options that the forward rebuild leaves on the table.
// Invalid operands, other targets and cancellation return no partial results.
func (ReversalService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: SQLite reversal requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if request.Target != platform.SQLite {
		return nil, fmt.Errorf("%w: SQLite table options on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	result := make([]schemaext.Reversal, 0, len(request.Changes))
	for _, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		change, ok := record.Value.(*Change)
		if !ok || record.Subject.Kind != objectidentity.KindTable || record.Subject.Name.Empty() {
			return nil, fmt.Errorf("%w: expected a SQLite table options change on a table", schemaext.ErrInvalidValue)
		}
		if err := ValidateChange(change); err != nil {
			return nil, err
		}
		result = append(result, schemaext.Reversal{
			Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: &Change{Before: &ObservedTable{Options: change.After.Options}, After: change.Before.Desired()}},
			ForwardState: []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: TableKind, Value: &ObservedTable{Options: change.After.Options}}},
			Strategy:     "rebuild the table with its original options",
		})
	}
	return result, nil
}
