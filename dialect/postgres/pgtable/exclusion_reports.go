package pgtable

import (
	"context"

	"ptah.run/core/schemaext"
	"ptah.run/internal/ownerservice"
)

// ExclusionReports names exclusion constraints and their captured-value count.
// Counting values establishes no claim about inspection completeness.
func ExclusionReports() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: ExclusionKind, DisplayName: "PostgreSQL exclusion constraints", Metrics: []schemaext.MetricDefinition{{Name: "postgres_exclusion_constraints", Help: "Captured PostgreSQL exclusion constraints"}}}}
}

// ReportValues validates and counts an ordered batch in either schema
// representation. Errors and cancellation return no partial report.
func (ExclusionService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, request, reportExclusion)
}

func reportExclusion(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
	if _, err := convertExclusion(as, value); err != nil {
		return schemaext.ValueReport{}, err
	}
	return ownerservice.Count(ExclusionKind, "postgres_exclusion_constraints"), nil
}
