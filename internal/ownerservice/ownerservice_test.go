package ownerservice_test

import (
	"context"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/feature/synonym"
	"ptah.run/internal/ownerservice"
)

// owner serves one target.
var owner = ownerservice.Owner{Label: "gauge", Serves: func(target string) bool { return target == "alpha" }}

// fading is a context that is canceled after a number of checks.
type fading struct {
	context.Context
	checks *int
}

func (f fading) Err() error {
	*f.checks--
	if *f.checks < 0 {
		return context.Canceled
	}
	return nil
}

func fadingAfter(ctx context.Context, checks int) context.Context {
	return fading{Context: ctx, checks: &checks}
}

func declared() schemaext.Value {
	return &synonym.DesiredSynonym{Synonym: synonym.Synonym{Name: "s", Target: "t"}}
}
func observed() schemaext.Value {
	return &synonym.ObservedSynonym{Synonym: synonym.Synonym{Name: "s", Target: "t"}}
}

func keep(_ schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	return value, nil
}

func count(schemaext.Representation, schemaext.Value) (schemaext.ValueReport, error) {
	return ownerservice.Count("gauge", "gauges"), nil
}

func revert(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	return schemaext.Reversal{Change: record}, nil
}

// However far a batch came, a canceled one has no result.
func TestLoops_ACanceledBatchHasNoResult(t *testing.T) {
	for checks := range 4 {
		c := qt.New(t)

		converted, err := owner.Convert(fadingAfter(c.Context(), checks), schemaext.ConversionRequest{Target: "alpha",
			From: schemaext.Desired, To: schemaext.Observed, Values: []schemaext.Value{declared(), declared()}}, keep)
		c.Assert(err, qt.ErrorIs, context.Canceled)
		c.Assert(converted, qt.IsNil)

		reversed, err := owner.Reverse(fadingAfter(c.Context(), checks), schemaext.ReversalRequest{Target: "alpha",
			Changes: make([]schemaext.ChangeRecord, 2)}, revert)
		c.Assert(err, qt.ErrorIs, context.Canceled)
		c.Assert(reversed, qt.IsNil)

		reported, err := ownerservice.Report(fadingAfter(c.Context(), checks), schemaext.ReportingRequest{
			Representation: schemaext.Desired, Values: []schemaext.Value{declared(), declared()}}, count)
		c.Assert(err, qt.ErrorIs, context.Canceled)
		c.Assert(reported, qt.IsNil)
	}
}

// The control: the same batches with one more check allowed succeed in full.
func TestLoops_AnUndisturbedBatchIsWhole(t *testing.T) {
	c := qt.New(t)
	batch := []schemaext.Value{declared(), observed()}

	converted, err := owner.Convert(fadingAfter(c.Context(), 4), schemaext.ConversionRequest{Target: "alpha",
		From: schemaext.Desired, To: schemaext.Observed, Values: batch}, keep)
	c.Assert(err, qt.IsNil)
	c.Assert(converted, qt.DeepEquals, batch)

	reversed, err := owner.Reverse(fadingAfter(c.Context(), 4), schemaext.ReversalRequest{Target: "alpha",
		Changes: make([]schemaext.ChangeRecord, 2)}, revert)
	c.Assert(err, qt.IsNil)
	c.Assert(reversed, qt.HasLen, 2)

	reported, err := ownerservice.Report(fadingAfter(c.Context(), 4), schemaext.ReportingRequest{Target: "other",
		Representation: schemaext.Desired, Values: batch}, count)
	c.Assert(err, qt.IsNil)
	c.Assert(reported, qt.HasLen, 2)
}

// An error of one value ends the batch without the values before it.
func TestLoops_AFailureHasNoResult(t *testing.T) {
	c := qt.New(t)
	refused := errors.New("refused")
	calls := 0

	converted, err := owner.Convert(c.Context(), schemaext.ConversionRequest{Target: "alpha", From: schemaext.Observed, To: schemaext.Desired,
		Values: []schemaext.Value{observed(), observed()}}, func(_ schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
		calls++
		return value, map[int]error{2: refused}[calls]
	})

	c.Assert(err, qt.Equals, refused)
	c.Assert(converted, qt.IsNil)
}

func TestConvert_RefusesARequestBeforeItsValues(t *testing.T) {
	var none context.Context
	tests := []struct {
		name    string
		ctx     context.Context
		request schemaext.ConversionRequest
		wantIs  error
		wantErr string
	}{
		{name: "no context", ctx: none, request: schemaext.ConversionRequest{Target: "alpha"}, wantIs: schemaext.ErrInvalidValue,
			wantErr: `.*conversion requires a context`},
		{name: "another target", ctx: t.Context(), request: schemaext.ConversionRequest{Target: "beta"}, wantIs: ptaherr.ErrUnsupportedDialect,
			wantErr: `.*gauge conversion on "beta"`},
		{name: "one representation", ctx: t.Context(), wantIs: schemaext.ErrInvalidValue, wantErr: `.*invalid gauge conversion direction`,
			request: schemaext.ConversionRequest{Target: "alpha", From: schemaext.Desired, To: schemaext.Desired}},
		{name: "no representation", ctx: t.Context(), wantIs: schemaext.ErrInvalidValue, wantErr: `.*invalid gauge conversion direction`,
			request: schemaext.ConversionRequest{Target: "alpha"}},
		{name: "a change", ctx: t.Context(), wantIs: schemaext.ErrInvalidValue, wantErr: `.*invalid gauge conversion direction`,
			request: schemaext.ConversionRequest{Target: "alpha", From: schemaext.Change, To: schemaext.Observed}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			converted, err := owner.Convert(test.ctx, test.request, keep)

			c.Assert(err, qt.ErrorIs, test.wantIs)
			c.Assert(err, qt.ErrorMatches, test.wantErr)
			c.Assert(converted, qt.IsNil)
		})
	}
}

func TestReport_RequiresASchemaRepresentation(t *testing.T) {
	c := qt.New(t)

	reported, err := ownerservice.Report(c.Context(), schemaext.ReportingRequest{}, count)

	c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue)
	c.Assert(err, qt.ErrorMatches, `.*reporting requires a schema representation`)
	c.Assert(reported, qt.IsNil)
}
