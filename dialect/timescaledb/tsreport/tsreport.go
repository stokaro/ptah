// Package tsreport describes captured TimescaleDB values for inventory and
// export-loss reports. It reads captured values only and never a server.
package tsreport

import (
	"context"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/timescaledb/tsschema"
	"ptah.run/internal/ownerservice"
)

// Service counts captured hypertables and continuous aggregates. Its zero
// value is ready for concurrent use.
type Service struct{}

// Definitions returns independent display labels and count metadata for both
// models. The labels are the family names export-loss reports print.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{
		{Kind: tsschema.HypertableKind, DisplayName: "hypertables", Metrics: []schemaext.MetricDefinition{
			{Name: "hypertables", Help: "Tables partitioned as TimescaleDB hypertables"},
		}},
		{Kind: tsschema.ContinuousAggregateKind, DisplayName: "continuous aggregates", Metrics: []schemaext.MetricDefinition{
			{Name: "continuous_aggregates", Help: "TimescaleDB continuous aggregates"},
		}},
	}
}

// ReportValues validates each value in its representation and returns one
// ordered report per value. Errors and cancellation expose no partial report.
func (Service) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, request, report)
}

func report(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
	metric, err := validate(value, as)
	if err != nil {
		return schemaext.ValueReport{}, err
	}
	return ownerservice.Count(value.Kind(), metric), nil
}

func validate(value schemaext.Value, representation schemaext.Representation) (string, error) {
	switch typed := value.(type) {
	case *tsschema.DesiredHypertable:
		if representation == schemaext.Desired {
			return "hypertables", tsschema.ValidateDesiredHypertable(typed)
		}
	case *tsschema.ObservedHypertable:
		if representation == schemaext.Observed {
			return "hypertables", tsschema.ValidateObservedHypertable(typed)
		}
	case *tsschema.DesiredContinuousAggregate:
		if representation == schemaext.Desired {
			return "continuous_aggregates", tsschema.ValidateDesiredContinuousAggregate(typed)
		}
	case *tsschema.ObservedContinuousAggregate:
		if representation == schemaext.Observed {
			return "continuous_aggregates", tsschema.ValidateObservedContinuousAggregate(typed)
		}
	}
	return "", fmt.Errorf("%w: TimescaleDB report has mismatched value %T for %q", schemaext.ErrInvalidValue, value, representation)
}
