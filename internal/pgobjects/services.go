package pgobjects

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
	"ptah.run/internal/ownerservice"
	"ptah.run/internal/sqlident"
)

// Service compares, projects and schedules database objects.
type Service struct{}

var serviceOwner = ownerservice.Owner{Label: "PostgreSQL object"}

func (Service) ReportValues(ctx context.Context, r schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, r, reportDefinition)
}

func reportDefinition(_ schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
	return ownerservice.Count(value.Kind(), "database_objects"), nil
}

func (Service) ConvertFeatures(ctx context.Context, r schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return serviceOwner.Convert(ctx, r, convertDefinition)
}

func convertDefinition(_ schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
	d, ok := value.(*Definition)
	if !ok {
		return nil, fmt.Errorf("unexpected database object %T", value)
	}
	if err := d.Validate(); err != nil {
		return nil, err
	}
	return d.Copy(), nil
}

func (Service) CompareObjects(ctx context.Context, r schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	result := schemaext.ObjectComparisonResult{Complete: true, Desired: r.Desired, Counts: []schemaext.ObjectCount{{Kind: ChangeKind}}}
	pairs, managed, err := comparisonPairs(r)
	if err != nil {
		return result, err
	}
	for _, k := range slices.Sorted(maps.Keys(pairs)) {
		change := pairs[k]
		d := change.After
		if d == nil {
			d = change.Before
		}
		switch {
		case change.After == nil:
			if !managed[d.Class] || r.Desired.Coverage.Lookup(Kind, d.Ref()).State != schemaext.Complete {
				continue
			}
			result.Counts[0].Removed++
		case change.Before == nil:
			seen := r.Current.Coverage.Lookup(Kind, d.Ref())
			if seen.State == schemaext.Uninspected {
				result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: Kind, Subject: d.Ref(), Reason: seen.Reason})
				continue
			}
			result.Counts[0].Added++
		default:
			result.Counts[0].Matched++
			change.Before.Schema = change.After.Schema
			if d.Function != "" && len(sqlident.SplitQualified(d.Function)) == 1 && change.Before.Function == quote(cmp.Or(r.Identifiers.DefaultSchema, "public"))+"."+d.Function {
				change.Before.Function = d.Function
			}
			change.After.Secret = change.Before.Secret
			if change.Before.Equal(change.After) {
				continue
			}
		}
		if change.Before != nil && change.Before.Secret {
			return result, fmt.Errorf("cannot replace or remove %s because its private mapping options cannot be reconstructed", k)
		}
		result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: d.Ref(), Value: change})
	}
	return result, ctx.Err()
}

func (Service) ReverseChanges(ctx context.Context, r schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return serviceOwner.Reverse(ctx, r, reverseChange)
}

func reverseChange(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
	c, ok := record.Value.(*Change)
	if !ok {
		return schemaext.Reversal{}, fmt.Errorf("unexpected database change %T", record.Value)
	}
	if err := c.Validate(); err != nil {
		return schemaext.Reversal{}, err
	}
	projection := schemaext.ProjectedValue{Placement: schemaext.ObjectPlacement, Kind: Kind}
	if c.After != nil {
		projection.Value = c.After.Copy()
	}
	return schemaext.Reversal{
		Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: &Change{Before: c.After.Copy(), After: c.Before.Copy()}},
		ForwardState: []schemaext.ProjectedValue{projection}, Strategy: "restore the previous PostgreSQL object declaration",
	}, nil
}

type steps = plangraph.Contribution[featureplan.Operation]

func (Service) PlanDeclarations(ctx context.Context, r featureplan.DeclarationRequest) (featureplan.DeclarationResult, error) {
	result := featureplan.DeclarationResult{Complete: true}
	plan := steps{Owner: Owner}
	for i, record := range r.Objects {
		d, ok := record.Value.(*Definition)
		if !ok {
			return result, fmt.Errorf("unexpected database declaration %T", record.Value)
		}
		receipt, err := planSteps(&plan, i, record.Ref, &Change{After: d}, featureplan.PhaseDefault)
		if err != nil {
			return result, err
		}
		result.Declarations = append(result.Declarations, featureplan.DeclarationPlan{Subject: record.Ref, Strategy: receipt.Strategy, Steps: receipt.Steps})
	}
	if len(plan.Steps) > 0 {
		if err := orderDependencies(&plan); err != nil {
			return result, err
		}
		result.Contributions = []steps{plan}
	}
	return result, ctx.Err()
}

func (Service) PlanFeatures(ctx context.Context, r featureplan.Request) (featureplan.Result, error) {
	result := featureplan.Result{Complete: true}
	plan := steps{Owner: Owner}
	for i, record := range r.Changes {
		c, ok := record.Value.(*Change)
		if !ok {
			return result, fmt.Errorf("unexpected database change %T", record.Value)
		}
		receipt, err := planSteps(&plan, i, record.Subject, c, featureplan.PhaseDependent)
		if err != nil {
			return result, err
		}
		result.Changes = append(result.Changes, receipt)
	}
	if len(plan.Steps) > 0 {
		if err := orderDependencies(&plan); err != nil {
			return result, err
		}
		result.Contributions = []steps{plan}
	}
	return result, ctx.Err()
}

func planSteps(plan *steps, i int, subject objectidentity.ID, c *Change, defaultPhase featureplan.Phase) (featureplan.ChangePlan, error) {
	result := featureplan.ChangePlan{Subject: subject, Kind: ChangeKind, Strategy: "apply the PostgreSQL object declaration"}
	if err := c.Validate(); err != nil {
		return result, err
	}
	objects := []*Definition{c.Before, c.After}
	edit := c.Before != nil && c.After != nil && c.After.Class == Server
	if edit {
		if c.After.Wrapper != c.Before.Wrapper {
			return result, fmt.Errorf("cannot change the foreign data wrapper of server %q while dependent objects may survive", c.After.Name)
		}
		objects = objects[1:]
		result.Strategy = "alter the PostgreSQL server options in place"
	}
	for _, d := range objects {
		if d == nil {
			continue
		}
		if d.Ref() != subject {
			return result, fmt.Errorf("database operation on %s cannot describe %s", subject, d.Ref())
		}
		op := &Operation{Object: d.Copy(), Drop: d == c.Before}
		action := plangraph.Create
		if edit {
			op.Previous = c.Before.Copy()
			action = plangraph.Alter
		}
		if op.Drop {
			action = plangraph.Drop
		}
		phase := defaultPhase
		switch d.Class {
		case Collation:
			phase = featureplan.PhasePrerequisite
		case Server, Foreign:
			phase = featureplan.PhaseType
		}
		id := plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("database/%06d/%s", i, action)}
		step := plangraph.Step[featureplan.Operation]{ID: id,
			Payload:     featureplan.Operation{Role: ast.StatementExtension, Phase: phase, Payload: op},
			Transaction: plangraph.TransactionAllowed, Impact: op.Effect(), Effects: []plangraph.Effect{{Subject: subject, Action: action}}}
		if len(result.Steps) != 0 {
			plan.Dependencies = append(plan.Dependencies, plangraph.Dependency{Before: result.Steps[0], After: id})
		}
		result.Steps = append(result.Steps, id)
		plan.Steps = append(plan.Steps, step)
	}
	return result, nil
}

func orderDependencies(plan *steps) error {
	for _, step := range plan.Steps {
		op, ok := step.Payload.Payload.(*Operation)
		if !ok {
			return fmt.Errorf("unexpected database operation %T", step.Payload.Payload)
		}
		if !slices.Contains([]string{Foreign, Mapping}, op.Object.Class) {
			continue
		}
		for _, candidate := range plan.Steps {
			server, ok := candidate.Payload.Payload.(*Operation)
			if !ok {
				return fmt.Errorf("unexpected database operation %T", candidate.Payload.Payload)
			}
			if server.Object.Class != Server || server.Object.Name != op.Object.Server || server.Drop != op.Drop {
				continue
			}
			dep := plangraph.Dependency{Before: candidate.ID, After: step.ID}
			if op.Drop {
				dep.Before, dep.After = dep.After, dep.Before
			}
			plan.Dependencies = append(plan.Dependencies, dep)
		}
	}
	return nil
}

func (c *Change) RemovesState() bool { return c != nil && c.After == nil }

func comparisonPairs(r schemaext.ObjectComparisonRequest) (map[string]*Change, map[string]bool, error) {
	pairs := make(map[string]*Change)
	managed := make(map[string]bool)
	for _, side := range []struct {
		desired bool
		list    schemaext.Objects
	}{{true, r.Desired.Objects}, {false, r.Current.Objects}} {
		objects, err := side.list.All()
		if err != nil {
			return nil, nil, err
		}
		for _, o := range objects {
			d, ok := o.Value.(*Definition)
			if !ok || d.Ref() != o.Ref {
				return nil, nil, fmt.Errorf("invalid database object %s", o.Ref)
			}
			d = d.Copy()
			key := d.Ref().Name.Normalized
			if d.Schema == "" && (d.Class == Collation || d.Class == Foreign) {
				effective := d.Copy()
				effective.Schema = r.Identifiers.DefaultSchema
				key = effective.Ref().Name.Normalized
			}
			if pairs[key] == nil {
				pairs[key] = &Change{}
			}
			if side.desired {
				pairs[key].After = d
				managed[d.Class] = true
			} else {
				pairs[key].Before = d
			}
		}
	}

	return pairs, managed, nil
}
