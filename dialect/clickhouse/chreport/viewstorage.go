package chreport

import (
	"context"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/ownerservice"
)

// The metrics of a view that carries storage of its own to report: the table
// it sends its rows to, or a stated inner table.
const (
	viewTargets = "clickhouse_materialized_view_targets"
	viewEngines = "clickhouse_materialized_view_engines"
)

// ViewStorageService reports captured materialized view storage without
// inspecting a database. Its zero value supports concurrent use.
type ViewStorageService struct{}

// ViewStorageDefinitions returns omission labels and count metadata for
// captured materialized view storage: the views that send their rows to a
// table, and the views that state the storage of their own. A view with the
// default storage has no value and counts as neither. Counts do not claim
// completeness of a database inspection.
func ViewStorageDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: chschema.ViewStorageKind, DisplayName: "ClickHouse materialized view storage", Metrics: []schemaext.MetricDefinition{
		{Name: viewEngines, Help: "Materialized views that state an engine for the rows they keep"},
		{Name: viewTargets, Help: "Materialized views that send their rows to a table with TO"},
	}}}
}

// ReportValues returns both ordered counts per valid value in the requested
// representation. A plain view contributes to neither count.
// Invalid values, nil context, and cancellation
// return no partial batch.
func (ViewStorageService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, request, reportViewStorage)
}

func reportViewStorage(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
	if err := validateViewStorageValue(value, as); err != nil {
		return schemaext.ValueReport{}, err
	}
	engines, targets := 0, 1
	if plainColumns(value) {
		targets = 0
	} else if statesInner(value) {
		engines, targets = 1, 0
	}
	return schemaext.ValueReport{Kind: chschema.ViewStorageKind, Counts: []schemaext.MetricCount{
		{Name: viewEngines, Value: engines}, {Name: viewTargets, Value: targets},
	}}, nil
}

func statesInner(value schemaext.Value) bool {
	switch v := value.(type) {
	case *chschema.DesiredViewStorage:
		return v.Inner != nil
	case *chschema.ObservedViewStorage:
		return v.Inner != nil
	}
	return false
}

func validateViewStorageValue(value schemaext.Value, representation schemaext.Representation) error {
	return validateRepresented(value, representation, "view storage", chschema.ValidateDesiredViewStorage, chschema.ValidateObservedViewStorage)
}

func plainColumns(value schemaext.Value) bool {
	switch v := value.(type) {
	case *chschema.DesiredViewStorage:
		return v.PlainColumns != ""
	case *chschema.ObservedViewStorage:
		return v.IsPlainView()
	}
	return false
}
