package chreport

import (
	"context"

	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chschema"
)

// viewsWithSecurity is the metric of the views that state whose rights they run
// with.
const viewsWithSecurity = "clickhouse_views_with_sql_security"

// ViewSecurityService reports captured security clauses of views without
// inspecting a database. Its zero value supports concurrent use.
type ViewSecurityService struct{}

// ViewSecurityDefinitions returns the omission label and count metadata for
// captured security clauses. Counts do not claim completeness of a database
// inspection.
func ViewSecurityDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: chschema.ViewSecurityKind, DisplayName: "ClickHouse view security", Metrics: []schemaext.MetricDefinition{
		{Name: viewsWithSecurity, Help: "Views and materialized views that state DEFINER or SQL SECURITY"},
	}}}
}

// ReportValues returns one ordered count per valid clause in the requested
// representation. Invalid values, nil context, and cancellation return no
// partial batch.
func (ViewSecurityService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return countValues(ctx, request, "view security", chschema.ViewSecurityKind, viewsWithSecurity,
		func(value schemaext.Value, representation schemaext.Representation) error {
			return validateRepresented(value, representation, "view security", chschema.ValidateDesiredViewSecurity, chschema.ValidateObservedViewSecurity)
		})
}
