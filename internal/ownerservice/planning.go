package ownerservice

import (
	"context"
	"errors"
	"fmt"

	"ptah.run/core/featureplan"
	"ptah.run/core/plangraph"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemavalidation"
)

// Strategies says what becomes of an owner's settings when the common plan acts
// on the table they belong to: one sentence, without a final stop, for each
// action. An empty one is an action the owner has no plan for.
type Strategies struct {
	// Subject names the settings with the verb that agrees with them, such as
	// "SQL Server placement has", in the refusal of an action without a plan.
	Subject                      string
	Create, Alter, Drop, Rebuild string
}

// For returns the strategy for action, or an error wrapping
// [ptaherr.ErrUnsupportedFeature] for an action without one.
func (s Strategies) For(action featureplan.ParentAction) (string, error) {
	strategy := map[featureplan.ParentAction]string{
		featureplan.CreateTable: s.Create, featureplan.AlterTable: s.Alter, featureplan.DropTable: s.Drop, featureplan.RebuildTable: s.Rebuild,
	}[action]
	if strategy == "" {
		return "", fmt.Errorf("%w: %s no plan for parent action %q", ptaherr.ErrUnsupportedFeature, s.Subject, action)
	}
	return strategy, nil
}

// Planner names an owner in the refusals of its planning service.
type Planner struct {
	// Feature is the stage a refusal comes from, such as "SQL Server placement
	// planning".
	Feature string
	// Model is the kind of the settings, and Change the kind of their change.
	Model, Change schemaext.Kind
}

// RefuseChange is a completed plan that refuses the change at position for err.
func (p Planner) RefuseChange(position int, err error) featureplan.Result {
	return refusal(featureplan.Diagnostic{Problem: p.Problem(p.Change, err), Change: new(position)})
}

// RefuseParent is a completed plan that refuses the operation on the table at
// position for err.
func (p Planner) RefuseParent(position int, err error) featureplan.Result {
	return refusal(featureplan.Diagnostic{Problem: p.Problem(p.Model, err), Parent: new(position)})
}

// Plan plans the changes of request, in order, with one, and then accounts for
// the settings on every table the common plan acts on, as [Planner.Receipts]
// does. An error of one refuses its change and with it the batch.
func (p Planner) Plan(
	ctx context.Context, request featureplan.Request, strategies Strategies,
	one func(request featureplan.Request, record schemaext.ChangeRecord, position int) (plangraph.Contribution[featureplan.Operation], featureplan.ChangePlan, error),
) (featureplan.Result, error) {
	result := featureplan.Result{Complete: true}
	for position, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		contribution, plan, err := one(request, record, position)
		if err != nil {
			return p.RefuseChange(position, err), nil
		}
		if len(contribution.Steps) > 0 {
			result.Contributions = append(result.Contributions, contribution)
		}
		result.Changes = append(result.Changes, plan)
	}
	receipts, refused := p.Receipts(request, strategies)
	if refused != nil {
		return *refused, nil
	}
	result.Parents = receipts
	if err := ctx.Err(); err != nil {
		return featureplan.Result{}, err
	}
	return result, nil
}

// Receipts accounts for the settings on every table the common plan acts on, by
// the strategy of its action. It returns a refusal instead for the first table
// whose action has none, and nothing for a request that asks for no receipts.
func (p Planner) Receipts(request featureplan.Request, strategies Strategies) ([]featureplan.ParentPlan, *featureplan.Result) {
	if len(request.ParentKinds) == 0 {
		return nil, nil
	}
	var receipts []featureplan.ParentPlan
	for position, table := range request.Tables {
		if table.Action == "" {
			continue
		}
		strategy, err := strategies.For(table.Action)
		if err != nil {
			return nil, new(p.RefuseParent(position, err))
		}
		receipts = append(receipts, featureplan.ParentPlan{Subject: table.Subject, Kind: p.Model, Action: table.Action, Strategy: strategy})
	}
	return receipts, nil
}

// Problem describes err, whose wrapped [schemaext.ErrInvalidValue] says that the
// request is invalid and not that the target lacks the feature.
func (p Planner) Problem(kind schemaext.Kind, err error) schemavalidation.Diagnostic {
	code := schemavalidation.UnsupportedFeature
	if errors.Is(err, schemaext.ErrInvalidValue) {
		code = schemavalidation.InvalidSchema
	}
	return schemavalidation.Diagnostic{Code: code, Kind: string(kind), Feature: p.Feature, Message: err.Error()}
}

func refusal(diagnostic featureplan.Diagnostic) featureplan.Result {
	return featureplan.Result{Complete: true, Diagnostics: []featureplan.Diagnostic{diagnostic}}
}
