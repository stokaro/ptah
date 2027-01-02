// Package ownerservice holds the steps the services of every feature owner
// share: the check of a request's context and target, and the loops of the
// three batch services, which convert, reverse and report values. An owner
// supplies what it does with one value.
//
// Every loop keeps one contract. It checks the context before each value and
// after the last one, and an error, cancellation included, comes with no
// result.
package ownerservice

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
)

// Owner is what the shared steps know of one feature owner. Each of its values
// is a constant of the owner's package, used for every request.
type Owner struct {
	// Label names the owner's values in a refusal, such as "PostgreSQL
	// extension" in "PostgreSQL extension conversion on "mysql"".
	Label string
	// Serves reports whether a target has the owner's values. Nil serves every
	// target, for an owner the runtime registers on its own targets alone.
	Serves func(target string) bool
}

// On is the owner of the values label names, which each of targets has. A target
// counts under its canonical name and under its aliases.
func On(label string, targets ...string) Owner {
	return Owner{Label: label, Serves: func(target string) bool { return slices.Contains(targets, platform.NormalizeDialect(target)) }}
}

// Check refuses a request without a context, a canceled one, and one for a
// target the owner does not serve. stage names the request, such as
// "comparison".
func (o Owner) Check(ctx context.Context, target, stage string) error {
	if ctx == nil {
		return fmt.Errorf("%w: %s requires a context", schemaext.ErrInvalidValue, stage)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.Serves != nil && !o.Serves(target) {
		return fmt.Errorf("%w: %s %s on %q", ptaherr.ErrUnsupportedDialect, o.Label, stage, target)
	}
	return nil
}

// Convert runs one for each value of a conversion, in order. from is the
// representation the values are in. It refuses a request that does not lead
// from one schema representation to the other, one without values included.
func (o Owner) Convert(
	ctx context.Context, request schemaext.ConversionRequest,
	one func(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error),
) ([]schemaext.Value, error) {
	if err := o.Check(ctx, request.Target, "conversion"); err != nil {
		return nil, err
	}
	if !schemaSide(request.From) || !schemaSide(request.To) || request.From == request.To {
		return nil, fmt.Errorf("%w: invalid %s conversion direction", schemaext.ErrInvalidValue, o.Label)
	}
	return each(ctx, request.Values, func(value schemaext.Value) (schemaext.Value, error) { return one(request.From, value) })
}

// Reverse runs one for each change of a reversal, in order.
func (o Owner) Reverse(
	ctx context.Context, request schemaext.ReversalRequest, one func(record schemaext.ChangeRecord) (schemaext.Reversal, error),
) ([]schemaext.Reversal, error) {
	if err := o.Check(ctx, request.Target, "reversal"); err != nil {
		return nil, err
	}
	return each(ctx, request.Changes, one)
}

// Report runs one for each value of a report, in order. as is the
// representation the request names, and one refuses a value of the other, as
// [Models.Validate] does. The target of a report is context and selects
// nothing, so it is not checked.
func (o Owner) Report(
	ctx context.Context, request schemaext.ReportingRequest,
	one func(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error),
) ([]schemaext.ValueReport, error) {
	if err := (Owner{}).Check(ctx, request.Target, "reporting"); err != nil {
		return nil, err
	}
	if !schemaSide(request.Representation) {
		return nil, fmt.Errorf("%w: reporting requires a schema representation", schemaext.ErrInvalidValue)
	}
	return each(ctx, request.Values, func(value schemaext.Value) (schemaext.ValueReport, error) {
		return one(request.Representation, value)
	})
}

func schemaSide(representation schemaext.Representation) bool {
	return representation == schemaext.Desired || representation == schemaext.Observed
}

// each is the one loop. The result of a batch is never nil.
func each[In, Out any](ctx context.Context, values []In, one func(In) (Out, error)) ([]Out, error) {
	result := make([]Out, 0, len(values))
	for _, value := range values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		done, err := one(value)
		if err != nil {
			return nil, err
		}
		result = append(result, done)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// Count is the report of one value of kind that counts once under metric.
func Count(kind schemaext.Kind, metric string) schemaext.ValueReport {
	return schemaext.ValueReport{Kind: kind, Counts: []schemaext.MetricCount{{Name: metric, Value: 1}}}
}
