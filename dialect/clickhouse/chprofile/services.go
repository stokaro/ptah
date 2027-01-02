package chprofile

import (
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
	"ptah.run/dialect/clickhouse/internal/serverobject"
)

var model = serverobject.Model[*Desired, *Observed]{Kind: kind, ValidateDesired: ValidateDesired, ValidateCurrent: ValidateObserved,
	Observed: (*Desired).Observed, Desired: (*Observed).Desired}

// CompareService compares declared and read profiles by name without database
// access. Its zero value is ready for concurrent use.
//
// A declared profile is created, or altered where it differs, and every profile
// the declaration does not name is kept and reported in
// [schemaext.ObjectComparisonResult.Unmanaged]. So a comparison never drops a
// profile; a migration removes one with DROP SETTINGS PROFILE. A profile of a
// configuration file is neither planned nor reported: a declaration of one is
// undecided, and the read holds no object for another.
type CompareService struct{}

// CompareObjects returns one change for each declared profile that differs, and
// counts the declared profiles it compared. Invalid input and cancellation
// return a zero result.
func (CompareService) CompareObjects(ctx context.Context, request schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	if err := kind.Check(ctx, request.Target, "comparison"); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	states, err := serverobject.States[*Desired, *Observed](kind, request)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	result := schemaext.ObjectComparisonResult{Complete: true, Desired: request.Desired, Counts: []schemaext.ObjectCount{{Kind: ChangeKind}}}
	for _, state := range states {
		switch {
		case state.Desired == nil:
			result.Unmanaged = append(result.Unmanaged, kind.Unmanaged(state.Ref))
		case state.Current == nil:
			if undecided, unknown := kind.Unknown(request.Current.Coverage, state.Ref); unknown {
				result.Undecided = append(result.Undecided, undecided)
				continue
			}
			result.Counts[0].Added++
			result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: state.Ref, Value: &Change{After: state.Desired.Copy()}})
		default:
			result.Counts[0].Matched++
			if sameSettings(state.Desired, state.Current) && state.Desired.To.Equal(state.Current.To) {
				continue
			}
			result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: state.Ref,
				Value: &Change{Before: state.Current.Copy(), After: state.Desired.Copy()}})
		}
	}
	return result, ctx.Err()
}

// PlanService plans profile changes and the profiles a whole-schema render
// declares. Its zero value is ready for concurrent use.
//
// The server refuses a statement that names a role or a profile it does not
// hold. So a profile is created or altered after the roles the plan creates and
// after the profiles it inherits.
type PlanService struct{}

// PlanFeatures returns complete receipts. Errors describe invalid requests or
// cancellation.
func (PlanService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := kind.Check(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	planned, err := planChanges(ctx, request.Changes, featureplan.PhaseDependent)
	if err != nil {
		return featureplan.Result{}, err
	}
	return serverobject.Plan(Owner, ChangeKind, planned, inheritance(planned)), ctx.Err()
}

// PlanDeclarations creates each declared profile for a whole-schema render,
// after the roles it applies to.
func (PlanService) PlanDeclarations(ctx context.Context, request featureplan.DeclarationRequest) (featureplan.DeclarationResult, error) {
	if err := kind.Check(ctx, request.Target, "planning"); err != nil {
		return featureplan.DeclarationResult{}, err
	}
	changes := make([]schemaext.ChangeRecord, len(request.Objects))
	for i, object := range request.Objects {
		declared, ok := object.Value.(*Desired)
		if !ok {
			return featureplan.DeclarationResult{}, refused("expected a desired settings profile, got %T", object.Value)
		}
		changes[i] = schemaext.ChangeRecord{Subject: object.Ref, Value: &Change{After: declared}}
	}
	planned, err := planChanges(ctx, changes, featureplan.PhaseDefault)
	if err != nil {
		return featureplan.DeclarationResult{}, err
	}
	dependencies := inheritance(planned)
	for _, profile := range planned {
		for _, host := range request.CommonSteps {
			if slices.ContainsFunc(host.Effects, createsRole) {
				dependencies = append(dependencies, plangraph.Dependency{Before: host.ID, After: profile.Steps[0].ID})
			}
		}
	}
	return serverobject.Declarations(Owner, planned, dependencies), ctx.Err()
}

func createsRole(effect plangraph.Effect) bool {
	return effect.Action == plangraph.Create && effect.Subject.Kind == objectidentity.KindRole
}

func planChanges(ctx context.Context, changes []schemaext.ChangeRecord, phase featureplan.Phase) ([]serverobject.Planned, error) {
	planned := make([]serverobject.Planned, 0, len(changes))
	for index, record := range changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		change, ok := record.Value.(*Change)
		if !ok {
			return nil, refused("expected a settings profile change, got %T", record.Value)
		}
		operation := &Operation{Name: record.Subject.Name.Source, Change: *change.Copy()}
		if err := operation.Validate(); err != nil {
			return nil, err
		}
		action, strategy := plangraph.Alter, "change the profile in place with ALTER SETTINGS PROFILE"
		switch {
		case change.Before == nil:
			action, strategy = plangraph.Create, "create the profile with CREATE SETTINGS PROFILE"
		case change.After == nil:
			action, strategy = plangraph.Drop, "drop the profile with DROP SETTINGS PROFILE"
		}
		planned = append(planned, serverobject.Planned{Subject: record.Subject, Strategy: strategy, Steps: []plangraph.Step[featureplan.Operation]{{
			ID:          plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("profile/%06d/%s", index, action)},
			Payload:     featureplan.Operation{Role: ast.StatementExtension, Payload: operation, Phase: phase},
			Effects:     []plangraph.Effect{{Subject: record.Subject, Action: action}},
			Transaction: plangraph.TransactionForbidden,
			Impact:      operation.Effect(),
		}}})
	}
	return planned, nil
}

// inheritance orders the step of each profile after the steps that create or
// alter the ones it inherits.
func inheritance(planned []serverobject.Planned) []plangraph.Dependency {
	steps := make(map[string]plangraph.StepID, len(planned))
	for _, profile := range planned {
		if profile.Steps[0].Payload.Payload.(*Operation).Change.After != nil {
			steps[profile.Subject.Name.Source] = profile.Steps[0].ID
		}
	}
	var dependencies []plangraph.Dependency
	for _, profile := range planned {
		declared := profile.Steps[0].Payload.Payload.(*Operation).Change.After
		if declared == nil {
			continue
		}
		for _, name := range declared.Inherit {
			if before, found := steps[name]; found {
				dependencies = append(dependencies, plangraph.Dependency{Before: before, After: profile.Steps[0].ID})
			}
		}
	}
	return dependencies
}

// ReverseService reconstructs the prior profile from complete operands. Its
// zero value is ready for concurrent use and never reads a database. A profile
// holds no data and its observation is all of its definition, so a reversal has
// no limitation.
type ReverseService struct{}

// ReverseChanges preserves input order and returns no partial result on error
// or cancellation.
func (ReverseService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if err := kind.Check(ctx, request.Target, "reversal"); err != nil {
		return nil, err
	}
	reversals := make([]schemaext.Reversal, 0, len(request.Changes))
	for _, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		change, ok := record.Value.(*Change)
		if !ok {
			return nil, refused("reversal requires a settings profile change, got %T", record.Value)
		}
		if err := ValidateChange(change); err != nil {
			return nil, err
		}
		strategy := "change the profile back to the definition the server held"
		switch {
		case change.Before == nil:
			strategy = "drop the created profile"
		case change.After == nil:
			strategy = "create the dropped profile again from its captured definition"
		}
		left := change.After.Observed()
		projection := schemaext.ProjectedValue{Placement: schemaext.ObjectPlacement, Kind: Kind}
		if left != nil {
			projection.Value = left.Copy()
		}
		reversals = append(reversals, schemaext.Reversal{Strategy: strategy, ForwardState: []schemaext.ProjectedValue{projection},
			Change: schemaext.ChangeRecord{Subject: record.Subject, Value: &Change{Before: left, After: change.Before.Desired()}}})
	}
	return reversals, ctx.Err()
}

// ConvertService converts profiles between their representations.
type ConvertService struct{}

// ConvertFeatures converts an ordered batch without mutating inputs.
func (ConvertService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return model.Convert(ctx, request)
}

// ReportService reports captured profiles without inspecting a server. Its zero
// value is ready for concurrent use.
type ReportService struct{}

const metric = "clickhouse_settings_profiles"

// Definitions returns independent omission labels and count metadata.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: Kind, DisplayName: "ClickHouse settings profiles",
		Metrics: []schemaext.MetricDefinition{{Name: metric, Help: "ClickHouse settings profiles SQL statements created"}}}}
}

// ReportValues returns one report per value. Errors and cancellation expose no
// partial report.
func (ReportService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return model.Report(ctx, request, metric)
}

// Selections is how a command's scope names a profile: by its name alone, under
// the type "settings_profile".
func Selections() selectext.Extension {
	return selectext.Extension{Owner: Owner, Selections: []selectext.Selection{{Kind: Kind, Type: "settings_profile", Naming: selectext.DatabaseWide}}}
}
