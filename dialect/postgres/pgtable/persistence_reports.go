package pgtable

import (
	"context"

	"ptah.run/core/schemaext"
	"ptah.run/internal/ownerservice"
)

// PersistenceReports names the feature and counts captured unlogged tables.
// Counts describe values, not the completeness of a schema inspection.
func PersistenceReports() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: PersistenceKind, DisplayName: "PostgreSQL table persistence settings",
		Metrics: []schemaext.MetricDefinition{{Name: "postgres_unlogged_tables", Help: "Tables with captured PostgreSQL UNLOGGED persistence"}}}}
}

// ReportValues reports an ordered batch without inspecting a server. Invalid
// representations, values, nil contexts and cancellation return no partial batch.
func (PersistenceService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return reportTableValues(ctx, request, PersistenceKind, "postgres_unlogged_tables", persistenceCount)
}

// reportTableValues reports each value of kind under metric, with the count
// countValue gives it in the representation the request names.
func reportTableValues(ctx context.Context, request schemaext.ReportingRequest,
	kind schemaext.Kind, metric string, countValue func(schemaext.Representation, schemaext.Value) (int, error),
) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, request, func(as schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
		count, err := countValue(as, value)
		if err != nil {
			return schemaext.ValueReport{}, err
		}
		return schemaext.ValueReport{Kind: kind, Counts: []schemaext.MetricCount{{Name: metric, Value: count}}}, nil
	})
}

func persistenceCount(representation schemaext.Representation, value schemaext.Value) (int, error) {
	converted, err := convertPersistence(representation, value)
	if err != nil {
		return 0, err
	}
	var unlogged bool
	switch typed := converted.(type) {
	case *DesiredPersistence:
		unlogged = typed.Unlogged
	case *ObservedPersistence:
		unlogged = typed.Unlogged
	}
	if unlogged {
		return 1, nil
	}
	return 0, nil
}
