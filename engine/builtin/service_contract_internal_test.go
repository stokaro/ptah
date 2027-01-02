package builtin

// White-box testing required: the contract belongs to the services of the
// bundled providers, which only this package assembles. A runtime checks the
// request and discards a result that comes with an error, so nothing behind it
// shows what a service returns to a program that calls it directly.

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/dialect/sqlite/sqlitetable"
	"ptah.run/feature/pgaggregate"
	"ptah.run/feature/synonym"
	"ptah.run/internal/mssqlplacement"
	"ptah.run/internal/mssqlstorage"
	"ptah.run/internal/oraclephysical"
)

// canceledAfter is a context that is canceled once it was asked for its error
// allowed times.
type canceledAfter struct {
	context.Context

	allowed int
}

func (c *canceledAfter) Err() error {
	if c.allowed--; c.allowed < 0 {
		return context.Canceled
	}
	return nil
}

// batchServices are the batch services of the bundled providers, each called
// with a batch that holds nothing. none reports a call that returned no result,
// as opposed to an empty one.
func batchServices(c *qt.C) map[string]func(context.Context) (none bool, count int, err error) {
	c.Helper()
	providers, err := bundledProviders()
	c.Assert(err, qt.IsNil)
	services := make(map[string]func(context.Context) (none bool, count int, err error))
	for _, provider := range providers {
		for _, conversion := range provider.Conversions {
			services[provider.ID+" converts "+string(conversion.Kinds[0])+" on "+conversion.Target] = func(ctx context.Context) (bool, int, error) {
				values, err := conversion.Service.ConvertFeatures(ctx, schemaext.ConversionRequest{
					Target: conversion.Target, From: schemaext.Desired, To: schemaext.Observed,
				})
				return values == nil, len(values), err
			}
		}
		for _, reversal := range provider.Reversals {
			services[provider.ID+" reverses "+string(reversal.Kinds[0])+" on "+reversal.Target] = func(ctx context.Context) (bool, int, error) {
				reversals, err := reversal.Service.ReverseChanges(ctx, schemaext.ReversalRequest{Target: reversal.Target})
				return reversals == nil, len(reversals), err
			}
		}
		for _, reporting := range provider.Reporting {
			services[provider.ID+" reports "+string(reporting.Representation)+" "+string(reporting.Definitions[0].Kind)] = func(ctx context.Context) (bool, int, error) {
				reports, err := reporting.Service.ReportValues(ctx, schemaext.ReportingRequest{Representation: reporting.Representation})
				return reports == nil, len(reports), err
			}
		}
	}
	return services
}

// An error comes with no result, a cancellation after the last value included.
func TestBatchServices_CancellationComesWithNoResult(t *testing.T) {
	services := batchServices(qt.New(t))
	qt.New(t).Assert(len(services) > 150, qt.IsTrue, qt.Commentf("%d services", len(services)))
	for name, call := range services {
		t.Run(name, func(t *testing.T) {
			c := qt.New(t)
			for allowed := range 2 {
				none, _, err := call(&canceledAfter{Context: t.Context(), allowed: allowed})
				c.Assert(err, qt.ErrorIs, context.Canceled, qt.Commentf("canceled after %d checks", allowed))
				c.Assert(none, qt.IsTrue, qt.Commentf("canceled after %d checks", allowed))
			}
			none, count, err := call(t.Context())
			c.Assert(err, qt.IsNil)
			c.Assert(none, qt.IsFalse)
			c.Assert(count, qt.Equals, 0)
		})
	}
}

// A conversion leads from one representation to the other, whether or not its
// batch holds a value.
func TestBatchServices_ConversionDirection(t *testing.T) {
	c := qt.New(t)
	providers, err := bundledProviders()
	c.Assert(err, qt.IsNil)
	for _, provider := range providers {
		for _, conversion := range provider.Conversions {
			t.Run(provider.ID+" converts "+string(conversion.Kinds[0])+" on "+conversion.Target, func(t *testing.T) {
				c := qt.New(t)
				for _, direction := range [][2]schemaext.Representation{
					{schemaext.Desired, schemaext.Desired}, {schemaext.Observed, schemaext.Observed}, {"", schemaext.Observed}, {schemaext.Desired, schemaext.Change},
				} {
					values, err := conversion.Service.ConvertFeatures(t.Context(), schemaext.ConversionRequest{
						Target: conversion.Target, From: direction[0], To: direction[1],
					})
					c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue, qt.Commentf("%q to %q", direction[0], direction[1]))
					c.Assert(values, qt.IsNil)
				}
			})
		}
	}
}

// A report names one representation of a schema.
func TestBatchServices_ReportRepresentation(t *testing.T) {
	c := qt.New(t)
	providers, err := bundledProviders()
	c.Assert(err, qt.IsNil)
	for _, provider := range providers {
		for _, reporting := range provider.Reporting {
			t.Run(provider.ID+" reports "+string(reporting.Representation)+" "+string(reporting.Definitions[0].Kind), func(t *testing.T) {
				c := qt.New(t)
				for _, representation := range []schemaext.Representation{"", schemaext.Change} {
					reports, err := reporting.Service.ReportValues(t.Context(), schemaext.ReportingRequest{Representation: representation})
					c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue, qt.Commentf("%q", representation))
					c.Assert(reports, qt.IsNil)
				}
			})
		}
	}
}

// A report refuses a value of the representation the request does not name. The
// pairs are valid values, so the representation is what each refusal is for.
func TestBatchServices_ReportRefusesTheOtherRepresentation(t *testing.T) {
	aggregate := pgaggregate.Definition{StateFunc: "int8inc", StateType: "bigint"}
	pairs := []struct{ desired, observed schemaext.Value }{
		{desired: &sqlitetable.DesiredTable{}, observed: &sqlitetable.ObservedTable{}},
		{desired: &sqlitetable.DesiredVirtual{Virtual: sqlitetable.Virtual{Module: "fts5"}}, observed: &sqlitetable.ObservedVirtual{Virtual: sqlitetable.Virtual{Module: "fts5"}}},
		{desired: &pgaggregate.Desired{Definition: aggregate}, observed: &pgaggregate.Observed{Definition: aggregate}},
		{desired: &mssqlplacement.Desired{Placement: mssqlplacement.Placement{DataSpace: "FG"}}, observed: &mssqlplacement.Observed{Placement: mssqlplacement.Placement{DataSpace: "FG"}}},
		{desired: &oraclephysical.Desired{Attributes: oraclephysical.Attributes{PctFree: 5, IniTrans: 3}}, observed: &oraclephysical.Observed{Attributes: oraclephysical.Attributes{PctFree: 5, IniTrans: 3}}},
		{desired: &mssqlstorage.DesiredFilegroup{Name: "FG"}, observed: &mssqlstorage.ObservedFilegroup{Name: "FG"}},
		{desired: &synonym.DesiredSynonym{Synonym: synonym.Synonym{Name: "s", Target: "dbo.t"}}, observed: &synonym.ObservedSynonym{Synonym: synonym.Synonym{Name: "s", Target: "dbo.t"}}},
		{desired: &chschema.DesiredColumn{Codec: "LZ4"}, observed: &chschema.ObservedColumn{Codec: "LZ4"}},
	}
	services := make(map[schemaext.Kind]schemaext.ReportingService)
	for _, provider := range must.Must(bundledProviders()) {
		for _, reporting := range provider.Reporting {
			for _, definition := range reporting.Definitions {
				services[definition.Kind] = reporting.Service
			}
		}
	}
	for _, pair := range pairs {
		t.Run(string(pair.desired.Kind()), func(t *testing.T) {
			c := qt.New(t)
			service, found := services[pair.desired.Kind()]
			c.Assert(found, qt.IsTrue)
			report := func(as schemaext.Representation, value schemaext.Value) ([]schemaext.ValueReport, error) {
				return service.ReportValues(t.Context(), schemaext.ReportingRequest{Representation: as, Values: []schemaext.Value{value}})
			}

			for as, value := range map[schemaext.Representation]schemaext.Value{schemaext.Desired: pair.desired, schemaext.Observed: pair.observed} {
				reports, err := report(as, value)
				c.Assert(err, qt.IsNil)
				c.Assert(reports, qt.HasLen, 1)
			}
			for as, value := range map[schemaext.Representation]schemaext.Value{schemaext.Desired: pair.observed, schemaext.Observed: pair.desired} {
				reports, err := report(as, value)
				c.Assert(err, qt.ErrorIs, schemaext.ErrInvalidValue, qt.Commentf("%s %T", as, value))
				c.Assert(reports, qt.IsNil)
			}
		})
	}
}
