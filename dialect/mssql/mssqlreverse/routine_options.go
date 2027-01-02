package mssqlreverse

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mssql/mssqldiff"
	"ptah.run/dialect/mssql/mssqlschema"
	"ptah.run/internal/ownerservice"
)

var routineOwner = ownerservice.On("SQL Server routine options", platform.SQLServer)

// RoutineOptionsService reverses a change of a routine's header options: the
// rollback replaces the routine again, with the options it held, the
// principal it ran as among them. Its zero value is ready for concurrent use.
type RoutineOptionsService struct{}

// ReverseChanges returns the inverse of each change, in order, with the
// options the forward change leaves as its predicted state. It performs no
// inspection. Errors and cancellation return no partial batch, and no input
// operand is changed.
func (RoutineOptionsService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return routineOwner.Reverse(ctx, request, reverseRoutineOptions)
}

func reverseRoutineOptions(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*mssqldiff.RoutineOptions)
	if !ok || !mssqlschema.HoldsRoutineOptions(record.Subject) {
		return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a routine options change on a routine", schemaext.ErrInvalidValue)
	}
	inverse, err := mssqldiff.RoutineOptionsReversal(change)
	if err != nil {
		return schemaext.Reversal{}, err
	}
	reversal := schemaext.Reversal{
		Change:   schemaext.ChangeRecord{Subject: record.Subject, Value: inverse},
		Strategy: "replace the routine with the options it held",
	}
	if inverse.Before != nil {
		reversal.ForwardState = []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: mssqlschema.RoutineOptionsKind, Value: inverse.Before.Clone()}}
	}
	return reversal, nil
}
