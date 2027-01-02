package mysqlplan

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/featureplan"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/mysql/mysqlschema"
	"ptah.run/internal/ownerservice"
)

// IndexService accounts for index options through the common table
// operations, as [TableService] does for table options: CREATE TABLE and ADD
// INDEX write them, an index that survives keeps them, and DROP TABLE and
// DROP INDEX remove them. Its zero value is ready for concurrent use.
type IndexService struct{}

// PlanFeatures returns a receipt for every table with a parent action, or a
// completed refusal, as [TableService.PlanFeatures] does.
func (IndexService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	return optionsPlan(ctx, request, mysqlschema.IndexKind, "MySQL index options")
}

// TableService accounts for table options through the common table
// operations. It plans no change of its own: CREATE TABLE writes the
// options, a table that survives keeps the ones it holds, and DROP TABLE
// removes them with the table. Its zero value is ready for concurrent use.
type TableService struct{}

// PlanFeatures returns a receipt for every table with a parent action, or a
// completed refusal. Errors describe invalid requests or cancellation.
func (TableService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	return optionsPlan(ctx, request, mysqlschema.TableKind, "MySQL table options")
}

// optionsPlan accounts for options of kind that a statement writes only when
// it creates their owner: it plans no change and gives every table with a
// parent action a receipt.
func optionsPlan(ctx context.Context, request featureplan.Request, kind schemaext.Kind, name string) (featureplan.Result, error) {
	if err := ownerservice.On(name, platform.MySQL, platform.MariaDB).Check(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	if len(request.ParentKinds) > 0 && !slices.Equal(request.ParentKinds, []schemaext.Kind{kind}) {
		return featureplan.Result{}, fmt.Errorf("%w: unsupported %s parent kinds", schemaext.ErrInvalidValue, name)
	}
	// The options have no change a plan carries out, so a refusal of one names
	// their own kind.
	planner := ownerservice.Planner{Feature: name + " planning", Model: kind, Change: kind}
	result := featureplan.Result{Complete: true}
	if len(request.Changes) > 0 {
		return planner.RefuseChange(0, fmt.Errorf("%s change only when their owner is created", name)), nil
	}
	receipts, refused := planner.Receipts(request, optionsStrategies(name))
	if refused != nil {
		return *refused, nil
	}
	result.Parents = receipts
	return result, ctx.Err()
}

// optionsStrategies says what the common table operations do with the options
// name calls.
func optionsStrategies(name string) ownerservice.Strategies {
	return ownerservice.Strategies{
		Subject: name + " have",
		Create:  "CREATE TABLE writes the declared " + name,
		Alter:   "the " + name + " stay as they are held; they change only when their owner is created",
		Drop:    "remove the " + name + " with the table",
		Rebuild: "the rebuilt table is created with the declared " + name,
	}
}
