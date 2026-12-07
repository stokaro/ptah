package chreport

import (
	"context"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// ColumnService reports captured column storage clauses, a column's CODEC
// and TTL, without inspecting a database. Its zero value supports concurrent
// use.
type ColumnService struct{}

// ColumnDefinitions returns omission labels and count metadata for captured
// column storage clauses. Counts do not claim completeness of a database
// inspection.
func ColumnDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: chschema.ColumnKind, DisplayName: "ClickHouse column storage", Metrics: []schemaext.MetricDefinition{
		{Name: "clickhouse_column_storage", Help: "Columns with a captured ClickHouse CODEC or TTL clause"},
	}}}
}

// ReportValues returns one ordered count per valid column storage value in
// the requested representation. Invalid values, nil context, and
// cancellation return no partial batch.
func (ColumnService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return countValues(ctx, request, "column storage", chschema.ColumnKind, "clickhouse_column_storage", validateColumnValue)
}

func validateColumnValue(value schemaext.Value, representation schemaext.Representation) error {
	return validateRepresented(value, representation, "column storage", chschema.ValidateDesiredColumn, chschema.ValidateObservedColumn)
}
