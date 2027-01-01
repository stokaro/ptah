// Package typereverse reverses captured PostgreSQL domain, composite type and
// range type changes for the owner of package pgtype, and reports what a
// rollback cannot recover. It never reads a database.
package typereverse

import (
	"context"
	"fmt"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/feature/pgtype"
)

// Service reconstructs the inverse of user type changes from their operands.
// Its zero value is ready for concurrent use.
//
// The inverse of a creation drops the type, and the inverse of a drop creates
// it again as the catalog held it. A surviving type goes back to its
// observation: what the forward change found different differs again, in the
// other direction. A composite type's attributes go back in place where
// ALTER TYPE reaches the old list, and by a drop and a creation where it does
// not, as a forward change would.
//
// A domain's CHECK constraints go back by name: the change names every
// constraint the migration adds, so the inverse drops those and adds back the
// ones the domain had.
//
// Values do not go back. An attribute the migration dropped is created again
// and holds NULL in every column of the type, and the inverse says so. So does
// the inverse of a type dropped with CASCADE, about the columns that went with
// it, where the request says that the forward plan's drops cascade.
type Service struct{}

// ReverseChanges preserves input order and returns no partial result on error
// or cancellation. ForwardState is a prediction, never inspection evidence.
func (Service) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: reversal requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !platform.IsPostgresFamily(request.Target) {
		return nil, fmt.Errorf("%w: PostgreSQL user type reversal on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	result := make([]schemaext.Reversal, 0, len(request.Changes))
	for _, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		reversed, err := reverse(request, record)
		if err != nil {
			return nil, err
		}
		result = append(result, reversed)
	}
	return result, ctx.Err()
}

func reverse(request schemaext.ReversalRequest, record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	if err := pgtype.ValidateRef(record.Subject); err != nil {
		return schemaext.Reversal{}, err
	}
	switch change := record.Value.(type) {
	case *pgtype.DomainChange:
		return reverseDomain(request, record, change)
	case *pgtype.CompositeChange:
		return reverseComposite(request, record, change)
	case *pgtype.RangeChange:
		return reverseRange(request, record, change)
	default:
		return schemaext.Reversal{}, fmt.Errorf("%w: reversal requires a user type change, got %T", schemaext.ErrInvalidValue, record.Value)
	}
}

// valid refuses an invalid change and one of another model than its subject
// names.
func valid(record schemaext.ChangeRecord, model schemaext.Kind, validation error) error {
	if validation != nil {
		return validation
	}
	if schemaext.Kind(record.Subject.Kind) != model {
		return fmt.Errorf("%w: a %s change for %s", schemaext.ErrInvalidValue, model, record.Subject)
	}
	return nil
}

// reversal assembles one reversal: the forward state at the subject, which is
// absent after a drop, and the strategy the reverse change follows.
func reversal(record schemaext.ChangeRecord, reversed schemaext.ChangeValue, forward schemaext.Value, strategy string) schemaext.Reversal {
	projection := schemaext.ProjectedValue{Placement: schemaext.ObjectPlacement, Kind: schemaext.Kind(record.Subject.Kind), Value: forward}
	return schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: record.Subject, Value: reversed},
		ForwardState: []schemaext.ProjectedValue{projection}, Strategy: strategy}
}

// recreation reverses a drop: the type is created again, and what a drop with
// CASCADE took with it is not.
func recreation(request schemaext.ReversalRequest, record schemaext.ChangeRecord, reversed schemaext.ChangeValue) schemaext.Reversal {
	label := pgtype.Label(record.Subject)
	result := reversal(record, reversed, nil, strategy(label, true, false))
	if request.CascadingDrops {
		result.Limitations = []string{fmt.Sprintf("The columns and other objects that the drop of %s %s removed with CASCADE are not created again, "+
			"and the values of those columns are not restored.", label, record.Subject.Path())}
	}
	return result
}

// strategy says what each direction of a reversal does, by which operand the
// forward change lacked.
func strategy(label string, before, after bool) string {
	switch {
	case !before:
		return "drop the " + label + " the forward plan created"
	case !after:
		return "create the " + label + " again as it was"
	default:
		return "change the " + label + " back to what it was"
	}
}

func reverseDomain(request schemaext.ReversalRequest, record schemaext.ChangeRecord, change *pgtype.DomainChange) (schemaext.Reversal, error) {
	if err := valid(record, pgtype.DomainKind, change.Validate()); err != nil {
		return schemaext.Reversal{}, err
	}
	label := pgtype.Label(record.Subject)
	if change.After == nil {
		return recreation(request, record, &pgtype.DomainChange{After: change.Before.Desired()}), nil
	}
	forward := change.After.Observed()
	if change.Before == nil {
		return reversal(record, &pgtype.DomainChange{Before: forward}, forward.Copy(), strategy(label, false, true)), nil
	}
	if !change.RebuildsType() {
		if change.Differ(pgtype.DiffCheck) {
			forward.Checks = change.ChecksAfter(record.Subject.Name.Source)
		} else {
			forward.Check, forward.Checks = change.Before.Check, change.Before.Copy().Checks
		}
		if !change.Differ(pgtype.DiffDefault) {
			forward.Default = change.Before.Default
		}
	}
	return reversal(record, &pgtype.DomainChange{Before: forward, After: change.Before.Desired(), Differs: change.Differs},
		forward.Copy(), strategy(label, true, true)), nil
}

func reverseComposite(request schemaext.ReversalRequest, record schemaext.ChangeRecord, change *pgtype.CompositeChange) (schemaext.Reversal, error) {
	if err := valid(record, pgtype.CompositeKind, change.Validate()); err != nil {
		return schemaext.Reversal{}, err
	}
	label := pgtype.Label(record.Subject)
	if change.After == nil {
		return recreation(request, record, &pgtype.CompositeChange{After: change.Before.Desired()}), nil
	}
	forward := change.After.Observed()
	if change.Before == nil {
		return reversal(record, &pgtype.CompositeChange{Before: forward}, forward.Copy(), strategy(label, false, true)), nil
	}
	reversed := &pgtype.CompositeChange{Before: forward, After: change.Before.Desired(), Differs: change.Differs}
	if change.Differ(pgtype.DiffAttributes) {
		// The delta is simulated again over the old list: the attributes
		// the forward change appended may have been in the middle of it, and
		// ALTER TYPE appends.
		reversed.Added, reversed.Removed = pgtype.AttributeDelta(change.Before.Attributes, forward.Attributes)
	}
	result := reversal(record, reversed, forward.Copy(), strategy(label, true, true))
	for _, attribute := range change.Removed {
		result.Limitations = append(result.Limitations, fmt.Sprintf("The values that attribute %s held in columns of %s %s are not restored; "+
			"the attribute is NULL in them after the rollback.", attribute, label, record.Subject.Path()))
	}
	return result, nil
}

func reverseRange(request schemaext.ReversalRequest, record schemaext.ChangeRecord, change *pgtype.RangeChange) (schemaext.Reversal, error) {
	if err := valid(record, pgtype.RangeKind, change.Validate()); err != nil {
		return schemaext.Reversal{}, err
	}
	label := pgtype.Label(record.Subject)
	if change.After == nil {
		return recreation(request, record, &pgtype.RangeChange{After: change.Before.Desired()}), nil
	}
	forward := change.After.Observed()
	if change.Before == nil {
		return reversal(record, &pgtype.RangeChange{Before: forward}, forward.Copy(), strategy(label, false, true)), nil
	}
	return reversal(record, &pgtype.RangeChange{Before: forward, After: change.Before.Desired(), Differs: change.Differs},
		forward.Copy(), strategy(label, true, true)), nil
}
