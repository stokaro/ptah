// Package crdbreverse reverses captured CockroachDB row-level TTL changes and
// reports the data that restoring a policy cannot recover.
package crdbreverse

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/cockroachdb/crdbdiff"
	"ptah.run/dialect/cockroachdb/crdbschema"
	"ptah.run/dialect/cockroachdb/internal/ttlsql"
	"ptah.run/internal/ownerservice"
)

var serviceOwner = ownerservice.On("CockroachDB", platform.CockroachDB)

// Service reconstructs row-level TTL from complete operands. Its zero value is
// ready for concurrent use and never reads a database.
type Service struct{}

// ReverseChanges preserves input order and returns no partial result on error
// or cancellation. Each reversal restores the captured prior policy, or its
// absence, in place. ForwardState predicts the policy the forward change
// leaves; it is a planning input, never inspection evidence.
func (Service) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return serviceOwner.Reverse(ctx, request, reverseChange)
}

func reverseChange(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*crdbdiff.RowTTL)
	if !ok {
		return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a CockroachDB row-level TTL change", schemaext.ErrInvalidValue)
	}
	return reverse(record, change)
}

func reverse(record schemaext.ChangeRecord, change *crdbdiff.RowTTL) (schemaext.Reversal, error) {
	if err := ttlsql.ValidateChange(change); err != nil {
		return schemaext.Reversal{}, err
	}
	reversed := &crdbdiff.RowTTL{After: change.Before.Desired()}
	forward := schemaext.ProjectedValue{Placement: schemaext.FacetPlacement, Kind: crdbschema.RowTTLKind}
	if change.After != nil {
		after, err := change.After.Observed()
		if err != nil {
			return schemaext.Reversal{}, err
		}
		reversed.Before, forward.Value = after, after.Clone()
	}
	result := schemaext.Reversal{
		Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: reversed},
		ForwardState: []schemaext.ProjectedValue{forward},
		Strategy:     "restore the captured row-level TTL storage parameters in place",
	}
	if change.Before == nil {
		result.Strategy = "remove the row-level TTL the forward change added"
	}
	if change.After != nil {
		result.Limitations = []string{"Restoring the prior row-level TTL cannot recover rows the job deleted under the forward policy."}
	}
	return result, nil
}
