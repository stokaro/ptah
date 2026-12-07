package chreport

import (
	"context"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// ViewStorageService reports captured materialized view targets without
// inspecting a database. Its zero value supports concurrent use.
type ViewStorageService struct{}

// ViewStorageDefinitions returns omission labels and count metadata for
// captured materialized view targets. Counts do not claim completeness of a
// database inspection.
func ViewStorageDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: chschema.ViewStorageKind, DisplayName: "ClickHouse materialized view target", Metrics: []schemaext.MetricDefinition{
		{Name: "clickhouse_materialized_view_targets", Help: "Materialized views that send their rows to a table with TO"},
	}}}
}

// ReportValues returns one ordered count per valid target in the requested
// representation. Invalid values, nil context, and cancellation return no
// partial batch.
func (ViewStorageService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return countValues(ctx, request, "view target", chschema.ViewStorageKind, "clickhouse_materialized_view_targets", validateViewStorageValue)
}

func validateViewStorageValue(value schemaext.Value, representation schemaext.Representation) error {
	return validateRepresented(value, representation, "view target",
		func(v *chschema.DesiredViewStorage) error { _, err := v.Observed(); return err },
		func(v *chschema.ObservedViewStorage) error { _, err := v.Desired(); return err })
}
