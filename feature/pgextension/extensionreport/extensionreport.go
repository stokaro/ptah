// Package extensionreport counts PostgreSQL extensions for inventory reports,
// for the owner of package pgextension. It reads captured values only.
package extensionreport

import (
	"context"
	"fmt"

	"ptah.run/core/schemaext"
	"ptah.run/feature/pgextension"
	"ptah.run/internal/ownerservice"
)

// extensionsMetric is the metric the count is reported under, the name the
// common schema statistics report extensions with.
const extensionsMetric = "extensions"

// Service counts extensions. Its zero value is ready for concurrent use.
type Service struct{}

// Definitions returns the report definitions of the extension model.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: pgextension.ExtensionKind, DisplayName: "extensions", Metrics: []schemaext.MetricDefinition{
		{Name: extensionsMetric, Help: "Extensions"},
	}}}
}

// ReportValues counts each extension once, in the representation the request
// names. A value of another representation or model is refused.
func (Service) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, request, report)
}

func report(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
	if err := validate(value, as); err != nil {
		return schemaext.ValueReport{}, err
	}
	return ownerservice.Count(value.Kind(), extensionsMetric), nil
}

func validate(value schemaext.Value, representation schemaext.Representation) error {
	switch typed := value.(type) {
	case *pgextension.DesiredExtension:
		if representation == schemaext.Desired {
			return pgextension.ValidateDesired(typed)
		}
	case *pgextension.ObservedExtension:
		if representation == schemaext.Observed {
			return pgextension.ValidateObserved(typed)
		}
	}
	return fmt.Errorf("%w: unexpected %s extension value %T", schemaext.ErrInvalidValue, representation, value)
}
