package chplan

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
)

// WorkloadEntityService plans changes to ClickHouse workload entities. Every
// change is one statement: CREATE, CREATE OR REPLACE, or DROP, run outside a
// transaction. Its zero value supports concurrent use without database
// access.
//
// The references between entities order the statements, because the server
// refuses an entity that names one it does not hold and a drop of one another
// entity still names (measured on 24.11.5, 25.8.33 and 26.11.9):
//
//   - an entity created or replaced runs after the creation or replacement of
//     each entity its declaration names, its parent workload and the
//     resources its settings name;
//   - a drop runs after every change to an entity whose current definition
//     names the dropped one, so children are dropped before their parent
//     and a workload stops naming a resource before the resource goes.
type WorkloadEntityService struct{}

// PlanFeatures returns complete receipts or a completed refusal with no usable
// prefix. Errors describe invalid requests or cancellation.
func (WorkloadEntityService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if ctx == nil {
		return featureplan.Result{}, fmt.Errorf("%w: workload entity planning requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return featureplan.Result{}, err
	}
	if request.Target != platform.ClickHouse {
		return featureplan.Result{}, fmt.Errorf("%w: ClickHouse workload entity planning on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	contribution, plans, refused, err := planWorkloadEntities(ctx, request.Changes)
	if err != nil {
		if canceled := ctx.Err(); canceled != nil {
			return featureplan.Result{}, canceled
		}
		return workloadEntityRefusal(err, refused), nil
	}
	result := featureplan.Result{Complete: true, Changes: plans}
	if len(contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	if err := ctx.Err(); err != nil {
		return featureplan.Result{}, err
	}
	return result, nil
}

// PlanDeclarations creates every declared entity for a whole-schema render,
// ordered as [WorkloadEntityService.PlanFeatures] orders creations: a parent
// and the resources a workload names before the workload.
func (WorkloadEntityService) PlanDeclarations(ctx context.Context, request featureplan.DeclarationRequest) (featureplan.DeclarationResult, error) {
	if ctx == nil {
		return featureplan.DeclarationResult{}, fmt.Errorf("%w: workload entity planning requires a context", schemaext.ErrInvalidValue)
	}
	if err := ctx.Err(); err != nil {
		return featureplan.DeclarationResult{}, err
	}
	if request.Target != platform.ClickHouse {
		return featureplan.DeclarationResult{}, fmt.Errorf("%w: ClickHouse workload entity planning on %q", ptaherr.ErrUnsupportedDialect, request.Target)
	}
	records := make([]schemaext.ChangeRecord, len(request.Objects))
	for i, object := range request.Objects {
		declared, ok := object.Value.(*chschema.DesiredWorkloadEntity)
		if !ok || declared == nil {
			return featureplan.DeclarationResult{}, fmt.Errorf("%w: expected a desired ClickHouse workload entity, got %T", schemaext.ErrInvalidValue, object.Value)
		}
		records[i] = schemaext.ChangeRecord{Subject: object.Ref, Value: &chdiff.WorkloadEntity{After: declared.Copy()}}
	}
	contribution, plans, refused, err := planWorkloadEntities(ctx, records)
	if err != nil {
		if canceled := ctx.Err(); canceled != nil {
			return featureplan.DeclarationResult{}, canceled
		}
		return featureplan.DeclarationResult{Complete: true, Diagnostics: []featureplan.DeclarationDiagnostic{{Object: new(refused),
			Problem: workloadEntityRefusal(err, refused).Diagnostics[0].Problem}}}, nil
	}
	result := featureplan.DeclarationResult{Complete: true}
	for _, plan := range plans {
		result.Declarations = append(result.Declarations, featureplan.DeclarationPlan{Subject: plan.Subject, Strategy: plan.Strategy, Steps: plan.Steps})
	}
	if len(contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	return result, ctx.Err()
}

// planWorkloadEntities plans one step for each change and the dependencies
// between them. On a refusal it returns the index of the change refused.
func planWorkloadEntities(ctx context.Context, records []schemaext.ChangeRecord) (plangraph.Contribution[featureplan.Operation], []featureplan.ChangePlan, int, error) {
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: "ptah.run/clickhouse"}
	changes := make([]*chdiff.WorkloadEntity, len(records))
	steps := make(map[string]plangraph.StepID, len(records))
	plans := make([]featureplan.ChangePlan, 0, len(records))
	for i, record := range records {
		if err := ctx.Err(); err != nil {
			return contribution, nil, i, err
		}
		step, plan, change, err := planWorkloadEntityChange(record)
		if err != nil {
			return contribution, nil, i, err
		}
		changes[i] = change
		steps[record.Subject.Name.Source] = step.ID
		contribution.Steps = append(contribution.Steps, step)
		plans = append(plans, plan)
	}
	for i, change := range changes {
		self := steps[records[i].Subject.Name.Source]
		if change.After != nil {
			for _, name := range change.After.References() {
				before, found := steps[name]
				if found && changes[workloadChangeIndex(records, name)].After != nil {
					contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: before, After: self})
				}
			}
			continue
		}
		dropped := records[i].Subject.Name.Source
		for j, other := range changes {
			if j != i && other.Before != nil && slices.Contains(other.Before.References(), dropped) {
				contribution.Dependencies = append(contribution.Dependencies,
					plangraph.Dependency{Before: steps[records[j].Subject.Name.Source], After: self})
			}
		}
	}
	return contribution, plans, 0, nil
}

func workloadChangeIndex(records []schemaext.ChangeRecord, name string) int {
	for i, record := range records {
		if record.Subject.Name.Source == name {
			return i
		}
	}
	return -1
}

func workloadEntityRefusal(err error, change int) featureplan.Result {
	refused := refusal(chdiff.WorkloadEntityKind, err, new(change), nil)
	refused.Diagnostics[0].Problem.Feature = "ClickHouse workload entity planning"
	return refused
}

func planWorkloadEntityChange(record schemaext.ChangeRecord) (plangraph.Step[featureplan.Operation], featureplan.ChangePlan, *chdiff.WorkloadEntity, error) {
	plan := featureplan.ChangePlan{Subject: record.Subject, Kind: chdiff.WorkloadEntityKind}
	cloned, err := record.Clone()
	if err != nil {
		return plangraph.Step[featureplan.Operation]{}, plan, nil, err
	}
	change, ok := cloned.Value.(*chdiff.WorkloadEntity)
	if !ok {
		return plangraph.Step[featureplan.Operation]{}, plan, nil, fmt.Errorf("%w: expected a ClickHouse workload entity change, got %T", schemaext.ErrInvalidValue, cloned.Value)
	}
	if err := chschema.ValidateWorkloadEntityRef(record.Subject); err != nil {
		return plangraph.Step[featureplan.Operation]{}, plan, nil, err
	}
	operation := &chast.WorkloadEntity{Name: record.Subject.Name.Source, Change: *change}
	if err := operation.Validate(); err != nil {
		return plangraph.Step[featureplan.Operation]{}, plan, nil, err
	}
	action, strategy := plangraph.Alter, "replace the entity in place with CREATE OR REPLACE; the entities that name it keep naming it"
	switch {
	case change.Before == nil:
		action, strategy = plangraph.Create, "create the entity with CREATE "+change.After.Noun()
	case change.After == nil:
		action, strategy = plangraph.Drop, "drop the workload with DROP "+change.Before.Noun()+"; the declaration states its parent but not it"
	}
	effects := []plangraph.Effect{{Subject: record.Subject, Action: action}}
	if change.After != nil {
		for _, name := range change.After.References() {
			effects = append(effects, plangraph.Effect{Subject: chschema.WorkloadEntityRef(name), Action: plangraph.Read})
		}
	}
	id := plangraph.StepID{Owner: "ptah.run/clickhouse", Name: "workload-entity/" + record.Subject.Name.Source + "/" + string(action)}
	step := plangraph.Step[featureplan.Operation]{
		ID:          id,
		Payload:     featureplan.Operation{Role: ast.StatementExtension, Payload: operation},
		Effects:     effects,
		Transaction: plangraph.TransactionForbidden, Impact: operation.Effect(),
	}
	plan.Strategy, plan.Steps = strategy, []plangraph.StepID{id}
	return step, plan, change, nil
}

