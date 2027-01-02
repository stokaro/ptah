package chreverse

import (
	"context"
	"fmt"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/ownerservice"
)

var indexOwner = ownerservice.On("ClickHouse index", platform.ClickHouse)

// IndexService reconstructs prior skipping-index settings from captured
// operands. It performs no inspection and does not recover materialized index
// data. Its zero value is ready for concurrent use.
type IndexService struct{}

// ReverseChanges returns ordered inverse settings and predicted forward
// settings. Both directions require replacement of the index definition; the
// common parent snapshot supplies its key expression. Errors and cancellation
// return no partial batch, and neither input operand is changed.
func (IndexService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return indexOwner.Reverse(ctx, request, reverseIndex)
}

func reverseIndex(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*chdiff.Index)
	if !ok || record.Subject.Kind != objectidentity.KindIndex || record.Subject.Name.Empty() || record.Subject.Parent.Empty() {
		return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a ClickHouse change on a table-owned index", schemaext.ErrInvalidValue)
	}
	if err := chdiff.ValidateIndex(change); err != nil {
		return schemaext.Reversal{}, err
	}
	after, err := change.After.Observed()
	if err != nil {
		return schemaext.Reversal{}, err
	}
	return schemaext.Reversal{
		Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: &chdiff.Index{Before: after, After: change.Before.Desired()}},
		ForwardState: []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: chschema.IndexKind, Value: after.Clone()}},
		Strategy:     "replace the index with its captured definition",
		Limitations:  []string{"Replacing a skipping index restores its definition but does not restore materialized index data for existing table parts."},
	}, nil
}
