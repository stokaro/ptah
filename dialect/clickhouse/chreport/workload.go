package chreport

import (
	"context"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// WorkloadEntityService reports captured workload entities, the resources
// and workloads of a server, without inspecting a database. Its zero value
// supports concurrent use.
type WorkloadEntityService struct{}

// WorkloadEntityDefinitions returns the omission label and count metadata for
// captured workload entities. Counts do not claim completeness of a server
// inspection.
func WorkloadEntityDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: chschema.WorkloadEntityKind, DisplayName: "ClickHouse resources and workloads",
		Metrics: []schemaext.MetricDefinition{
			{Name: "clickhouse_workload_entities", Help: "ClickHouse resources and workloads captured as owned feature objects"},
		}}}
}

// ReportValues returns one ordered count per valid entity in the requested
// representation. Invalid values, nil context, and cancellation return no
// partial batch.
func (WorkloadEntityService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return countValues(ctx, request, "workload entity", chschema.WorkloadEntityKind, "clickhouse_workload_entities", validateWorkloadEntityValue)
}

func validateWorkloadEntityValue(value schemaext.Value, representation schemaext.Representation) error {
	return validateRepresented(value, representation, "workload entity",
		chschema.ValidateDesiredWorkloadEntity, chschema.ValidateObservedWorkloadEntity)
}
