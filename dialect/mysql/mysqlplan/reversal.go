package mysqlplan

import (
	"context"
	"fmt"

	"ptah.run/core/objectidentity"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqldiff"
	"ptah.run/dialect/mysql/mysqlschema"
)

// ReversalService reverses the changes [IndexBlockSizeService] plans: the
// rollback replaces the index or the primary key again with the hint it held. Its zero value is
// ready for concurrent use.
type ReversalService struct{}

// ReverseChanges returns the inverse of each change, in order, with the hint
// the forward change leaves as its predicted state. It performs no
// inspection. Errors and cancellation return no partial batch, and no input
// operand is changed.
func (ReversalService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return blockSizeOwner.Reverse(ctx, request, reverseBlockSize)
}

func reverseBlockSize(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*mysqldiff.IndexBlockSize)
	if !ok || !mysqlschema.HoldsBlockSize(record.Subject) {
		return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a MySQL block size change on a table's index or primary key", schemaext.ErrInvalidValue)
	}
	inverse, err := mysqldiff.IndexBlockSizeReversal(change)
	if err != nil {
		return schemaext.Reversal{}, err
	}
	return schemaext.Reversal{
		Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: inverse},
		ForwardState: []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: mysqlschema.IndexBlockSizeKind, Value: inverse.Before.Clone()}},
		Strategy:     "replace the " + ownerNoun[record.Subject.Kind == objectidentity.KindPrimaryKey] + " with the block size it held",
	}, nil
}

// PartitionReversalService reverses the changes [PartitionService] plans:
// the rollback changes the table's partitioning back to the one it held. Its
// zero value is ready for concurrent use.
type PartitionReversalService struct{}

// ReverseChanges returns the inverse of each change, in order, with the
// partitioning the forward change leaves as its predicted state. It performs
// no inspection. Errors and cancellation return no partial batch, and no input
// operand is changed.
func (PartitionReversalService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return partitionOwner.Reverse(ctx, request, reversePartition)
}

func reversePartition(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	change, ok := record.Value.(*mysqldiff.Partition)
	if !ok || record.Subject.Kind != objectidentity.KindTable {
		return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a MySQL partitioning change on a table", schemaext.ErrInvalidValue)
	}
	if err := mysqldiff.ValidatePartition(change); err != nil {
		return schemaext.Reversal{}, err
	}
	inverse := &mysqldiff.Partition{}
	if change.After != nil {
		inverse.Before = new(mysqlschema.ObservedPartition(mysqlschema.Partitioning(*change.After).Copy()))
	}
	if change.Before != nil {
		inverse.After = change.Before.Desired()
	}
	reversal := schemaext.Reversal{
		Change:   schemaext.ChangeRecord{Subject: record.Subject, Value: inverse},
		Strategy: "change the table's partitioning back to the one it held",
	}
	if inverse.Before != nil {
		reversal.ForwardState = []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: mysqlschema.PartitionKind, Value: inverse.Before.Clone()}}
	}
	return reversal, nil
}
