package chreverse

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

// WorkloadEntityService reverses changes to ClickHouse workload entities from
// their captured operands. It performs no inspection. Its zero value is ready
// for concurrent use.
//
// A created entity is dropped, a dropped one is created again from its
// captured definition, and a replaced one is replaced back with the definition
// the server held. An entity holds no data and its observation is the whole
// definition the server keeps, so each inverse restores the entity completely
// and carries no limitation. The reverse plan orders the inverses as any batch
// of workload entity changes is ordered: a created child is dropped before the
// parent created with it, and a workload stops naming a created resource
// before the resource is dropped.
type WorkloadEntityService struct{}

// ReverseChanges returns ordered inverse changes and the entity each forward
// change leaves. A change it cannot reverse is refused with the entity's name.
// Errors and cancellation return no partial batch, and no input operand is
// changed.
func (WorkloadEntityService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: workload entity reversal requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if request.Target != platform.ClickHouse {
		return nil, fmt.Errorf("%w: ClickHouse workload entity reversal on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	result := make([]schemaext.Reversal, 0, len(request.Changes))
	for _, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		change, ok := record.Value.(*chdiff.WorkloadEntity)
		if !ok {
			return nil, fmt.Errorf("%w: reversal requires a ClickHouse workload entity change, got %T", schemaext.ErrInvalidValue, record.Value)
		}
		if err := chschema.ValidateWorkloadEntityRef(record.Subject); err != nil {
			return nil, err
		}
		reversal, err := reverseWorkloadEntity(record, change)
		if err != nil {
			return nil, fmt.Errorf("no reversal for ClickHouse workload entity %q: %w", record.Subject.Name.Source, err)
		}
		result = append(result, reversal)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func reverseWorkloadEntity(record schemaext.ChangeRecord, change *chdiff.WorkloadEntity) (schemaext.Reversal, error) {
	if err := chdiff.ValidateWorkloadEntity(change); err != nil {
		return schemaext.Reversal{}, err
	}
	// A nil Value states that the forward change leaves no entity.
	projection := schemaext.ProjectedValue{Placement: schemaext.ObjectPlacement, Kind: chschema.WorkloadEntityKind}
	var left *chschema.ObservedWorkloadEntity
	if change.After != nil {
		after, err := change.After.Observed()
		if err != nil {
			return schemaext.Reversal{}, err
		}
		left, projection.Value = after, after.Copy()
	}
	var strategy string
	switch {
	case change.Before == nil:
		strategy = "drop the created entity with DROP " + change.After.Noun()
	case change.After == nil:
		strategy = "create the dropped entity again from its captured definition with CREATE " + change.Before.Noun()
	default:
		strategy = "replace the entity back with its captured definition with CREATE OR REPLACE " + change.Before.Noun()
	}
	return schemaext.Reversal{
		Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: &chdiff.WorkloadEntity{Before: left, After: change.Before.Desired()}},
		ForwardState: []schemaext.ProjectedValue{projection},
		Strategy:     strategy,
	}, nil
}
