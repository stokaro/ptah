package pgsettings

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
	"ptah.run/internal/facetindex"
	"ptah.run/internal/ownerservice"
)

type Service struct{ Class string }

func (s Service) owner() ownerservice.Owner {
	return ownerservice.Owner{Label: "PostgreSQL " + s.Class + " setting"}
}

func (s Service) ReportValues(ctx context.Context, r schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return ownerservice.Report(ctx, r, func(_ schemaext.Representation, value schemaext.Value) (schemaext.ValueReport, error) {
		if _, err := s.setting(value); err != nil {
			return schemaext.ValueReport{}, err
		}
		return ownerservice.Count(value.Kind(), s.Class), nil
	})
}

func (s Service) ConvertFeatures(ctx context.Context, r schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return s.owner().Convert(ctx, r, func(from schemaext.Representation, value schemaext.Value) (schemaext.Value, error) {
		setting, err := s.setting(value)
		if err != nil {
			return nil, err
		}
		converted := setting.Copy()
		if from == schemaext.Observed {
			converted.ReadOnly = false
		}
		return converted, nil
	})
}

// setting refuses a value that is not a valid setting of the service's class.
func (s Service) setting(value schemaext.Value) (*Setting, error) {
	setting, ok := value.(*Setting)
	if !ok || setting.Class != s.Class {
		return nil, fmt.Errorf("expected a %s setting", s.Class)
	}
	return setting, setting.Validate()
}

func (s Service) CompareFacets(ctx context.Context, r schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	result := schemaext.FacetComparisonResult{Complete: true, Desired: r.Desired}
	kind := Kind(s.Class)
	indexed := facetindex.New(r)
	for _, owner := range r.Owners {
		if !owner.Desired || !owner.Current || !indexed.Includes(kind, owner.Subject) {
			continue
		}
		after, found, err := schemaext.FacetAs[*Setting](indexed.DesiredValues(owner.Subject), kind)
		if err != nil {
			return result, err
		}
		if !found {
			continue
		}
		before, found, err := schemaext.FacetAs[*Setting](indexed.CurrentValues(owner.Subject), kind)
		if err != nil {
			return result, err
		}
		if !found {
			if seen := r.Current.Coverage.Lookup(kind, owner.Subject); seen.State == schemaext.Uninspected {
				result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Subject: owner.Subject, Kind: kind, Reason: seen.Reason})
				continue
			}
			before = &Setting{Class: s.Class, Value: map[string]string{Access: "heap", Replica: "DEFAULT"}[s.Class]}
		}
		if before.Equal(after) {
			continue
		}
		change := &Change{Before: *before.Copy(), After: *after.Copy()}
		if err := change.Validate(); err != nil {
			return result, err
		}
		result.Changes = append(result.Changes, schemaext.FacetChange{Kind: kind, Change: schemaext.ChangeRecord{Subject: owner.Subject, Value: change}})
	}
	return result, ctx.Err()
}

func (s Service) ReverseChanges(ctx context.Context, r schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return s.owner().Reverse(ctx, r, func(record schemaext.ChangeRecord) (schemaext.Reversal, error) {
		change, ok := record.Value.(*Change)
		if !ok || change.After.Class != s.Class {
			return schemaext.Reversal{}, fmt.Errorf("expected a %s change", s.Class)
		}
		if err := change.Validate(); err != nil {
			return schemaext.Reversal{}, err
		}
		inverse := &Change{Before: *change.After.Copy(), After: *change.Before.Copy()}
		return schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: record.Subject, Value: inverse}, Strategy: "restore the previous table setting",
			ForwardState: []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: Kind(s.Class), Value: change.After.Copy()}}}, nil
	})
}

func (s Service) PlanFeatures(ctx context.Context, r featureplan.Request) (featureplan.Result, error) {
	result := featureplan.Result{Complete: true}
	kind := Kind(s.Class)
	plan := plangraph.Contribution[featureplan.Operation]{Owner: Owner}
	for i, record := range r.Changes {
		change, ok := record.Value.(*Change)
		if !ok || change.After.Class != s.Class {
			return result, fmt.Errorf("expected a %s change", s.Class)
		}
		if err := change.Validate(); err != nil {
			return result, err
		}
		if !slices.ContainsFunc(r.Tables, func(t featureplan.Table) bool {
			return t.Subject.Key() == record.Subject.Key() && t.Desired.HasTable() && t.Current.HasTable()
		}) {
			return result, fmt.Errorf("%s change requires a surviving table", s.Class)
		}
		id := plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("%s/%06d", s.Class, i)}
		setting := record.Subject
		setting.Kind = objectidentity.Kind(kind)
		plan.Steps = append(plan.Steps, plangraph.Step[featureplan.Operation]{ID: id,
			Payload:     featureplan.Operation{Role: ast.AlterExtension, Parent: record.Subject, Payload: &Operation{*change.Copy()}},
			Effects:     []plangraph.Effect{{Subject: record.Subject, Action: plangraph.Read}, {Subject: setting, Action: plangraph.Alter}},
			Transaction: plangraph.TransactionAllowed, Impact: change.Effect()})
		result.Changes = append(result.Changes, featureplan.ChangePlan{Subject: record.Subject, Kind: change.Kind(), Strategy: "alter the table setting in place", Steps: []plangraph.StepID{id}})
	}
	if len(plan.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{plan}
	}
	if slices.Contains(r.ParentKinds, kind) {
		for _, table := range r.Tables {
			if table.Action != "" {
				result.Parents = append(result.Parents, featureplan.ParentPlan{Subject: table.Subject, Action: table.Action, Kind: kind, Strategy: "carry the setting with the table declaration"})
			}
		}
	}
	return result, ctx.Err()
}
