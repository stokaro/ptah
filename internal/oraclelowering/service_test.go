package oraclelowering_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ptaherr"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemapreparation"
	"ptah.run/internal/oraclelowering"
)

func TestLowerDesired_FailurePath(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	tests := []struct {
		name    string
		ctx     context.Context
		request schemapreparation.LoweringRequest
		want    error
	}{
		{name: "no schema", ctx: t.Context(), request: schemapreparation.LoweringRequest{Target: "oracle"}, want: schemapreparation.ErrInvalid},
		{name: "canceled", ctx: canceled, request: schemapreparation.LoweringRequest{Target: "oracle", Desired: &schemamodel.Database{}}, want: context.Canceled},
		{name: "another target", ctx: t.Context(), request: schemapreparation.LoweringRequest{Target: "postgres", Desired: &schemamodel.Database{}}, want: ptaherr.ErrUnsupportedDialect},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			got, err := oraclelowering.Service{}.LowerDesired(test.ctx, test.request)
			c.Assert(err, qt.ErrorIs, test.want)
			c.Assert(got, qt.IsNil)
		})
	}
}
