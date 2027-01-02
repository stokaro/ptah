// Package crdbreport describes captured CockroachDB row-level TTL for reports.
package crdbreport

import (
	"context"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/cockroachdb/crdbschema"
	"ptah.run/internal/ownerservice"
)

// Service reports captured row-level TTL without inspecting a server. Its zero
// value is usable and safe for concurrent calls.
type Service struct{}

// Definitions returns independent omission labels and count metadata. The count
// describes captured values, never the completeness of a catalog read.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: crdbschema.RowTTLKind, DisplayName: "CockroachDB row-level TTL", Metrics: []schemaext.MetricDefinition{
		{Name: "cockroachdb_row_ttl_tables", Help: "Tables with a captured CockroachDB row-level TTL"},
	}}}
}

// ReportValues validates the representation and returns one ordered report per
// table value. Errors and cancellation expose no partial report. Nil context or
// invalid values wrap schemaext.ErrInvalidValue; inputs remain unchanged.
func (Service) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, request, report)
}

func report(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
	if err := validateValue(value, as); err != nil {
		return schemaext.ValueReport{}, err
	}
	return ownerservice.Count(crdbschema.RowTTLKind, "cockroachdb_row_ttl_tables"), nil
}

func validateValue(value schemaext.Value, representation schemaext.Representation) error {
	switch value := value.(type) {
	case *crdbschema.DesiredRowTTL:
		if representation == schemaext.Desired {
			return crdbschema.ValidateDesired(value)
		}
	case *crdbschema.ObservedRowTTL:
		if representation == schemaext.Observed {
			return crdbschema.ValidateObserved(value)
		}
	}
	return fmt.Errorf("%w: CockroachDB row-level TTL report has mismatched value %T for %q", schemaext.ErrInvalidValue, value, representation)
}
