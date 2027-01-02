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

var columnOwner = ownerservice.On("ClickHouse column storage", platform.ClickHouse)

// ColumnService reconstructs a column's prior CODEC and TTL from captured
// operands. It performs no inspection. Its zero value is ready for concurrent
// use.
type ColumnService struct{}

// ReverseChanges returns ordered inverse changes, each setting back the
// clauses the server held, and the clauses each forward change leaves. Errors
// and cancellation return no partial batch, and no input operand is changed.
func (ColumnService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return columnOwner.Reverse(ctx, request, reverseColumn)
}

func reverseColumn(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*chdiff.Column)
	if !ok || record.Subject.Kind != objectidentity.KindColumn || record.Subject.Name.Empty() {
		return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a ClickHouse change on a column", schemaext.ErrInvalidValue)
	}
	if err := chdiff.ValidateColumn(change); err != nil {
		return schemaext.Reversal{}, err
	}
	// A nil Value states that the forward change leaves neither clause.
	forward := schemaext.ProjectedValue{Placement: schemaext.FacetPlacement, Kind: chschema.ColumnKind}
	if change.After != (chdiff.ColumnClauses{}) {
		forward.Value = &chschema.ObservedColumn{Codec: change.After.Codec, TTL: change.After.TTL}
	}
	return schemaext.Reversal{
		Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: &chdiff.Column{Before: change.After, After: change.Before}},
		ForwardState: []schemaext.ProjectedValue{forward},
		Strategy:     "set the column's codec and TTL back in place",
	}, nil
}
