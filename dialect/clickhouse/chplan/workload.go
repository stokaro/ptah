package chplan

import (
	"context"
	"errors"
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
	planned, err := planWorkloadEntities(ctx, request.Changes)
	if refused, ok := errors.AsType[*workloadRefusal](err); ok {
		return workloadEntityRefusal(refused.err, refused.index), nil
	}
	if err != nil {
		return featureplan.Result{}, err
	}
	result := featureplan.Result{Complete: true, Changes: planned.plans}
	if len(planned.contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{planned.contribution}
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
	planned, err := planWorkloadEntities(ctx, records)
	if refused, ok := errors.AsType[*workloadRefusal](err); ok {
		return featureplan.DeclarationResult{Complete: true, Diagnostics: []featureplan.DeclarationDiagnostic{{Object: new(refused.index),
			Problem: workloadEntityRefusal(refused.err, refused.index).Diagnostics[0].Problem}}}, nil
	}
	if err != nil {
		return featureplan.DeclarationResult{}, err
	}
	result := featureplan.DeclarationResult{Complete: true}
	for _, plan := range planned.plans {
		result.Declarations = append(result.Declarations, featureplan.DeclarationPlan{Subject: plan.Subject, Strategy: plan.Strategy, Steps: plan.Steps})
	}
	if len(planned.contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{planned.contribution}
	}
	return result, ctx.Err()
}

// entityPlan is the steps and receipts of a batch of changes.
type entityPlan struct {
	contribution plangraph.Contribution[featureplan.Operation]
	plans        []featureplan.ChangePlan
}

// workloadRefusal is a change the planner refuses, by its index in the batch.
type workloadRefusal struct {
	index int
	err   error
}

func (r *workloadRefusal) Error() string { return r.err.Error() }

func (r *workloadRefusal) Unwrap() error { return r.err }

// planWorkloadEntities plans one step for each change and the dependencies
// between them. A refusal is a [*workloadRefusal] naming the change.
func planWorkloadEntities(ctx context.Context, records []schemaext.ChangeRecord) (entityPlan, error) {
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: "ptah.run/clickhouse"}
	changes := make([]*chdiff.WorkloadEntity, len(records))
	steps := make(map[string]plangraph.StepID, len(records))
	plans := make([]featureplan.ChangePlan, 0, len(records))
	for i, record := range records {
		if err := ctx.Err(); err != nil {
			return entityPlan{}, err
		}
		planned, err := planWorkloadEntityChange(record)
		if err != nil {
			return entityPlan{}, &workloadRefusal{index: i, err: err}
		}
		changes[i] = planned.change
		steps[record.Subject.Name.Source] = planned.step.ID
		contribution.Steps = append(contribution.Steps, planned.step)
		plans = append(plans, planned.plan)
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
	return entityPlan{contribution: contribution, plans: plans}, nil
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

// plannedEntity is one change's step, its receipt and the change itself.
type plannedEntity struct {
	step   plangraph.Step[featureplan.Operation]
	plan   featureplan.ChangePlan
	change *chdiff.WorkloadEntity
}

func planWorkloadEntityChange(record schemaext.ChangeRecord) (plannedEntity, error) {
	plan := featureplan.ChangePlan{Subject: record.Subject, Kind: chdiff.WorkloadEntityKind}
	cloned, err := record.Clone()
	if err != nil {
		return plannedEntity{}, err
	}
	change, ok := cloned.Value.(*chdiff.WorkloadEntity)
	if !ok {
		return plannedEntity{}, fmt.Errorf("%w: expected a ClickHouse workload entity change, got %T", schemaext.ErrInvalidValue, cloned.Value)
	}
	if err := chschema.ValidateWorkloadEntityRef(record.Subject); err != nil {
		return plannedEntity{}, err
	}
	operation := &chast.WorkloadEntity{Name: record.Subject.Name.Source, Change: *change}
	if err := operation.Validate(); err != nil {
		return plannedEntity{}, err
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
	return plannedEntity{step: step, plan: plan, change: change}, nil
}
