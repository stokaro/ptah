package mysqlplan

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/featureplan"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/ownerservice"
)

var columnOwner = ownerservice.On("MySQL column settings", mysqlschema.Targets()...)

// ColumnService accounts for the column settings of
// [mysqlschema.ColumnSettingsKind] through the common table operations. It
// plans no operation of its own: a column definition writes the declared
// settings, a column that survives keeps the ones it holds unless the common
// plan rewrites it, and DROP TABLE removes them with the table. Its zero
// value is ready for concurrent use.
type ColumnService struct{}

// PlanFeatures returns a receipt for every table with a parent action, or a
// completed refusal of a change, which no comparison of these settings
// reports. Errors describe invalid requests or cancellation.
func (ColumnService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := columnOwner.Check(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	if len(request.ParentKinds) > 0 && !slices.Equal(request.ParentKinds, []schemaext.Kind{mysqlschema.ColumnSettingsKind}) {
		return featureplan.Result{}, fmt.Errorf("%w: unsupported MySQL column settings parent kinds", schemaext.ErrInvalidValue)
	}
	result := featureplan.Result{Complete: true}
	if len(request.Changes) > 0 {
		return columnPlanner.RefuseChange(0, fmt.Errorf("MySQL column settings change only with their column's definition")), nil
	}
	receipts, refused := columnPlanner.Receipts(request, columnStrategies)
	if refused != nil {
		return *refused, nil
	}
	result.Parents = receipts
	return result, ctx.Err()
}

// columnPlanner refuses what the service cannot plan. The settings have no change
// of their own, so a refusal of one names their kind.
var columnPlanner = ownerservice.Planner{Feature: "MySQL column settings planning", Model: mysqlschema.ColumnSettingsKind, Change: mysqlschema.ColumnSettingsKind}

// columnStrategies says what the common table operations do with the settings.
var columnStrategies = ownerservice.Strategies{
	Subject: "MySQL column settings have",
	Create:  "each column definition writes its declared settings",
	Alter:   "a column keeps the settings it holds; a column the plan rewrites is written with its declared settings",
	Drop:    "remove the settings with the table",
	Rebuild: "the rebuilt table's column definitions write the declared settings",
}
