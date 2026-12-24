package chplan

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

// ViewSecurityService plans changes to the security clause of views. A view
// that the common plan keeps changes in place with chast.ModifyViewSecurity: a
// materialized view keeps its rows, and a plain view keeps its comment. A view
// that the common plan writes again, because its query changes too, is created
// with its declared clause, so this service accounts for the change and
// contributes no step. The zero value supports concurrent use without database
// access.
type ViewSecurityService struct{}

// PlanFeatures returns complete receipts or a completed refusal with no usable
// prefix. It refuses what ClickHouse cannot do to a materialized view the plan
// keeps, which is taking its clause away, and INVOKER on a materialized view.
// Errors describe invalid requests or cancellation.
func (ViewSecurityService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if ctx == nil {
		return featureplan.Result{}, fmt.Errorf("%w: view security planning requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return featureplan.Result{}, err
	}
	if request.Target != platform.ClickHouse {
		return featureplan.Result{}, fmt.Errorf("%w: ClickHouse view security planning on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	if len(request.ParentKinds) > 0 {
		return featureplan.Result{}, fmt.Errorf("%w: ClickHouse view security planning takes no parent kinds", schemaext.ErrInvalidValue)
	}
	result := featureplan.Result{Complete: true}
	for i, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		contribution, plan, err := planViewSecurityChange(request, record, i)
		if err != nil {
			refused := refusal(chdiff.ViewSecurityKind, err, new(i), nil)
			refused.Diagnostics[0].Problem.Feature = "ClickHouse view security planning"
			return refused, nil
		}
		if len(contribution.Steps) > 0 {
			result.Contributions = append(result.Contributions, contribution)
		}
		result.Changes = append(result.Changes, plan)
	}
	if err := ctx.Err(); err != nil {
		return featureplan.Result{}, err
	}
	return result, nil
}

func planViewSecurityChange(request featureplan.Request, record schemaext.ChangeRecord, position int) (plangraph.Contribution[featureplan.Operation], featureplan.ChangePlan, error) {
	var contribution plangraph.Contribution[featureplan.Operation]
	plan := featureplan.ChangePlan{Subject: record.Subject, Kind: chdiff.ViewSecurityKind}
	change, ok := record.Value.(*chdiff.ViewSecurity)
	view := record.Subject.Kind == objectidentity.KindView || record.Subject.Kind == objectidentity.KindMatView
	if !ok || !view || record.Subject.Name.Empty() {
		return contribution, plan, fmt.Errorf("%w: expected a ClickHouse security change on a view", schemaext.ErrInvalidValue)
	}
	if err := chdiff.ValidateViewSecurity(change); err != nil {
		return contribution, plan, err
	}
	plain := record.Subject.Kind == objectidentity.KindView
	if plain && commonCreates(request, record.Subject) {
		plan.Strategy = "the common plan writes the view again with CREATE OR REPLACE VIEW, which states the security the view is to have"
		return contribution, plan, nil
	}
	if !plain && change.After != nil && change.After.Mode == chschema.SecurityInvoker {
		return contribution, plan, fmt.Errorf("%w: ClickHouse does not run a materialized view with SQL SECURITY INVOKER; declare DEFINER or NONE for %s", ptaherr.ErrUnsupportedFeature, record.Subject)
	}
	replaced, err := commonReplacement(request, record.Subject)
	if err != nil {
		return contribution, plan, err
	}
	if replaced {
		plan.Strategy = "the materialized view replacement creates the view again with its declared security; the rows it held are discarded"
		return contribution, plan, nil
	}
	// ClickHouse has no ALTER that takes the clause away. A plain view without
	// one runs as INVOKER does, so the ALTER states that mode.
	after := chschema.ViewSecurity{Mode: chschema.SecurityInvoker}
	switch {
	case change.After != nil:
		after = change.After.ViewSecurity
	case !plain:
		return contribution, plan, fmt.Errorf("%w: %s loses its security clause, which only replacing the view does, and the plan keeps the view",
			ptaherr.ErrUnsupportedFeature, record.Subject)
	}
	contribution.Owner = "ptah.run/clickhouse"
	operation := &chast.ModifyViewSecurity{Security: after}
	id := plangraph.StepID{Owner: contribution.Owner, Name: fmt.Sprintf("view-security/%d", position)}
	contribution.Steps = []plangraph.Step[featureplan.Operation]{{
		ID: id, Payload: featureplan.Operation{Role: ast.AlterExtension, Parent: record.Subject, Payload: operation},
		Effects:     []plangraph.Effect{{Subject: record.Subject, Action: plangraph.Alter}},
		Transaction: plangraph.TransactionForbidden, Impact: operation.Effect(),
	}}
	plan.Strategy = "change the security of the view in place; a materialized view keeps its rows"
	plan.Steps = []plangraph.StepID{id}
	return contribution, plan, nil
}

// commonCreates reports whether a step of the common plan creates subject,
// which for a plain view is the CREATE OR REPLACE VIEW that writes it again.
func commonCreates(request featureplan.Request, subject objectidentity.ID) bool {
	return slices.ContainsFunc(request.CommonSteps, func(step featureplan.CommonStep) bool {
		return slices.ContainsFunc(step.Effects, func(effect plangraph.Effect) bool {
			return effect.Subject.Key() == subject.Key() && effect.Action == plangraph.Create
		})
	})
}
