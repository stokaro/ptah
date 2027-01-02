package mysqlreport

import (
	"context"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/ownerservice"
)

// The column settings metrics. A read reports a character set for every text
// column, so the observed count includes inherited ones.
const (
	ColumnCharsetMetric  = "mysql_column_character_sets"
	ColumnOnUpdateMetric = "mysql_column_on_update_clauses"
)

// ColumnService reports [mysqlschema.ColumnSettingsKind] values.
type ColumnService struct{}

// ColumnDefinitions declares the column settings label and metrics.
func ColumnDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: mysqlschema.ColumnSettingsKind, DisplayName: "MySQL column settings", Metrics: []schemaext.MetricDefinition{
		{Name: ColumnCharsetMetric, Help: "Columns with a captured MySQL-family character set"},
		{Name: ColumnOnUpdateMetric, Help: "Columns with a captured MySQL-family ON UPDATE clause"},
	}}}
}

// ReportValues counts each value's character set and ON UPDATE clause,
// reporting both metrics for every value: the runtime refuses a report that
// leaves one out. A value of the other representation is refused.
func (ColumnService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, request, reportColumn)
}

func reportColumn(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
	settings, err := reportedSettings(value, as)
	if err != nil {
		return schemaext.ValueReport{}, err
	}
	return schemaext.ValueReport{Kind: mysqlschema.ColumnSettingsKind, Counts: []schemaext.MetricCount{
		{Name: ColumnCharsetMetric, Value: counted[settings.Charset != ""]},
		{Name: ColumnOnUpdateMetric, Value: counted[settings.OnUpdate != ""]},
	}}, nil
}

func reportedSettings(value schemaext.Value, representation schemaext.Representation) (mysqlschema.ColumnSettings, error) {
	switch typed := value.(type) {
	case *mysqlschema.DesiredColumnSettings:
		if representation == schemaext.Desired {
			return mysqlschema.ColumnSettings{Charset: typed.Charset, OnUpdate: typed.OnUpdate}, mysqlschema.ValidateDesiredColumnSettings(typed)
		}
	case *mysqlschema.ObservedColumnSettings:
		if representation == schemaext.Observed {
			return mysqlschema.ColumnSettings{Charset: typed.Charset, OnUpdate: typed.OnUpdate}, mysqlschema.ValidateObservedColumnSettings(typed)
		}
	}
	return mysqlschema.ColumnSettings{}, fmt.Errorf("%w: MySQL column settings report has mismatched value %T for %q", schemaext.ErrInvalidValue, value, representation)
}

// counted is what a value adds to a metric: one when it states what the metric
// counts, zero otherwise.
var counted = map[bool]int{true: 1, false: 0}
