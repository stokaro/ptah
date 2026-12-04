package chreverse

import (
	"context"
	"fmt"

	"ptah.run/core/objectidentity"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

// ColumnService reconstructs a column's prior CODEC and TTL from captured
// operands. It performs no inspection. Its zero value is ready for concurrent
// use.
type ColumnService struct{}

// ReverseChanges returns ordered inverse changes, each setting back the
// clauses the server held, and the clauses each forward change leaves. Errors
// and cancellation return no partial batch, and no input operand is changed.
func (ColumnService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: column storage reversal requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if request.Target != platform.ClickHouse {
		return nil, fmt.Errorf("%w: ClickHouse column storage reversal on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	result := make([]schemaext.Reversal, 0, len(request.Changes))
	for _, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		change, ok := record.Value.(*chdiff.Column)
		if !ok || record.Subject.Kind != objectidentity.KindColumn || record.Subject.Name.Empty() {
			return nil, fmt.Errorf("%w: reversal requires a ClickHouse change on a column", schemaext.ErrInvalidValue)
		}
		if err := chdiff.ValidateColumn(change); err != nil {
			return nil, err
		}
		// A nil Value states that the forward change leaves neither clause.
		forward := schemaext.ProjectedValue{Placement: schemaext.FacetPlacement, Kind: chschema.ColumnKind}
		if change.After != (chdiff.ColumnClauses{}) {
			forward.Value = &chschema.ObservedColumn{Codec: change.After.Codec, TTL: change.After.TTL}
		}
		result = append(result, schemaext.Reversal{
			Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: &chdiff.Column{Before: change.After, After: change.Before}},
			ForwardState: []schemaext.ProjectedValue{forward},
			Strategy:     "set the column's codec and TTL back in place",
		})
	}
	return result, ctx.Err()
}
