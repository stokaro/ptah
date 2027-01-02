package synonym

import (
	"context"
	"fmt"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/namedobject"
	"ptah.run/internal/ownerservice"
)

// model is the synonym as [namedobject] compares, reverses, converts and
// reports it.
func model() namedobject.Model[*DesiredSynonym, *ObservedSynonym, *Change] {
	return namedobject.Model[*DesiredSynonym, *ObservedSynonym, *Change]{
		Owner: ownerservice.Owner{Label: "synonym", Serves: supported},
		Models: ownerservice.Models[*DesiredSynonym, *ObservedSynonym]{
			Noun: "synonym", ValidateDesired: ValidateDesired, ValidateObserved: ValidateObserved,
			Observed: (*DesiredSynonym).Observed, Desired: (*ObservedSynonym).Desired,
		},
		Kind: Kind, ChangeKind: ChangeKind, Metric: "synonyms",
		ValidateRef: ValidateRef, Key: identityKey,
		DesiredLabel:  func(v *DesiredSynonym) string { return v.QualifiedName() },
		ObservedLabel: func(v *ObservedSynonym) string { return v.QualifiedName() },
		Accept:        func(target string, v *DesiredSynonym) error { return validateTarget(target, v.Synonym) },
		SameValue: func(semantics identifier.Semantics, declared *DesiredSynonym, observed *ObservedSynonym) bool {
			return SameTarget(semantics, declared.Target, observed.Target)
		},
		Duplicate: func(first, second schemaext.Object) error {
			return fmt.Errorf("%w: synonyms %s and %s are one synonym under the target's identifier rules",
				schemaext.ErrDuplicate, first.Ref.Path(), second.Ref.Path())
		},
		Change: func(observed *ObservedSynonym, declared *DesiredSynonym) *Change {
			return (&Change{Before: observed, After: declared}).Copy()
		},
		Operands: func(change *Change) (*ObservedSynonym, *DesiredSynonym, error) {
			if err := ValidateChange(change); err != nil {
				return nil, nil, err
			}
			return change.Before, change.After, nil
		},
	}
}

// CompareService compares declared and read synonyms without database access.
// Its zero value is ready for concurrent use.
//
// Synonyms are matched by alias under the target's identifier rules, the
// connection's default schema included. A synonym both sides hold whose target
// differs is retargeted, which is one change rather than a drop and an add,
// so a plan and a reader both see that the two statements belong together.
// Targets are compared without their quoting and under the connection's
// identifier rules, see [SameTarget]. A synonym the database holds and a source that cannot declare
// one leaves out is adopted into the declaration rather than dropped.
type CompareService struct{}

// CompareObjects returns a complete comparison, and counts the synonyms it
// compares: the ones both sides hold, a retargeted one included, the creations
// and the drops. A synonym it leaves alone or adopts is counted on neither
// side. Invalid input and cancellation return a zero result.
func (CompareService) CompareObjects(ctx context.Context, request schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	return model().Compare(ctx, request)
}

// identityKey is a synonym's alias under the target's identifier rules, see
// [Synonym.RefWith]: an alias in the connection's default schema written with
// the schema and one written without it are one synonym, as they are on the
// server.
func identityKey(semantics identifier.Semantics, ref objectidentity.ID) (objectidentity.Key, bool) {
	return Synonym{Schema: ref.Schema.Source, Name: ref.Name.Source}.RefWith(semantics).Key(), true
}

// PlanService plans synonym changes and the synonyms a whole-schema render
// declares. Its zero value is ready for concurrent use.
//
// Neither engine requires the target to exist, so a statement reads nothing
// else and its owner orders it by the synonym alone. The window it joins
// depends on what may name the synonym, see [changePhase].
type PlanService struct{}

// changePhase is the host window a synonym change joins on target, and the
// strategy its receipt states.
//
// On Oracle a synonym may stand for a type, and a routine's signature or a
// column may name the type through it. Oracle compiles a routine whose
// signature names a synonym that does not exist yet as INVALID, reports no
// error, and lists none of its arguments in ALL_ARGUMENTS, so the next read
// finds no result type and every plan replaces the routine; measured on
// 21.3.0.0.0 and 23.26.3.0.0 (stokaro/ptah#6892). A change there joins the type
// window: created and retargeted before the routines and tables, and dropped
// after them. A synonym it creates or retargets is compiled again once they
// exist, see [compileStep].
//
// A SQL Server synonym names a table, a view or a routine and never a type, and
// the change joins the dependent window: after the tables, views and routines
// a target may name are created, and before any of them is dropped.
func changePhase(target string) (featureplan.Phase, string) {
	if platform.NormalizeDialect(target) == platform.Oracle {
		return featureplan.PhaseType, "create or retarget the synonym before the routines and tables that may name it, " +
			"compile it once they exist, and drop it after them"
	}
	return featureplan.PhaseDependent, "create, drop or retarget the synonym once the objects it may name exist, and before any of them is dropped"
}

// PlanFeatures returns complete receipts. Errors describe invalid requests or
// cancellation.
func (PlanService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := model().Check(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	if len(request.ParentKinds) != 0 {
		return featureplan.Result{}, fmt.Errorf("%w: a synonym has no table parent to assess", schemaext.ErrInvalidValue)
	}
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: Owner}
	result := featureplan.Result{Complete: true}
	for index, change := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		value, ok := change.Value.(*Change)
		if !ok {
			return featureplan.Result{}, fmt.Errorf("%w: expected a synonym change, got %T", schemaext.ErrInvalidValue, change.Value)
		}
		if err := ValidateChange(value); err != nil {
			return featureplan.Result{}, err
		}
		if value.After != nil {
			if err := validateTarget(request.Target, value.After.Synonym); err != nil {
				return featureplan.Result{}, err
			}
		}
		phase, strategy := changePhase(request.Target)
		step := planStep(request.Identifiers, index, value, phase)
		contribution.Steps = append(contribution.Steps, step)
		steps := []plangraph.StepID{step.ID}
		if compile, ok := compileStep(request.Target, request.Identifiers, index, value); ok {
			contribution.Steps = append(contribution.Steps, compile)
			contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: step.ID, After: compile.ID})
			steps = append(steps, compile.ID)
		}
		result.Changes = append(result.Changes, featureplan.ChangePlan{Subject: change.Subject, Kind: ChangeKind,
			Strategy: strategy, Steps: steps})
	}
	if len(contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	return result, ctx.Err()
}

// declarationPlacement is how a whole-schema render places a declared synonym
// on target: the phase its step asks for, the strategy its receipt states, and
// whether it follows every common step.
//
// On Oracle it is a prerequisite, created after the schema statements and
// before the rest, for the reason [changePhase] gives. It is not the type span
// a migration plan uses: a render places a routine whose signature names no
// type it declares before that span, and a synonym is not a declared type.
//
// On SQL Server it follows every object the render creates, since a target may
// be any of them.
func declarationPlacement(target string) (featureplan.Phase, string, bool) {
	if platform.NormalizeDialect(target) == platform.Oracle {
		return featureplan.PhasePrerequisite, "create the synonym before the routines and tables that may name it", false
	}
	return featureplan.PhaseDefault, "create the synonym after every object the render creates", true
}

// PlanDeclarations creates each declared synonym for a whole-schema render,
// placed as [declarationPlacement] says.
func (PlanService) PlanDeclarations(ctx context.Context, request featureplan.DeclarationRequest) (featureplan.DeclarationResult, error) {
	if err := model().Check(ctx, request.Target, "planning"); err != nil {
		return featureplan.DeclarationResult{}, err
	}
	result := featureplan.DeclarationResult{Complete: true}
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: Owner}
	for index, object := range request.Objects {
		if err := ctx.Err(); err != nil {
			return featureplan.DeclarationResult{}, err
		}
		declared, ok := object.Value.(*DesiredSynonym)
		if !ok || declared == nil {
			return featureplan.DeclarationResult{}, fmt.Errorf("%w: expected a desired synonym, got %T", schemaext.ErrInvalidValue, object.Value)
		}
		if err := ValidateDesired(declared); err != nil {
			return featureplan.DeclarationResult{}, err
		}
		if err := validateTarget(request.Target, declared.Synonym); err != nil {
			return featureplan.DeclarationResult{}, err
		}
		phase, strategy, last := declarationPlacement(request.Target)
		step := planStep(request.Identifiers, index, &Change{After: declared}, phase)
		if last {
			for _, common := range request.CommonSteps {
				contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: common.ID, After: step.ID})
			}
		}
		contribution.Steps = append(contribution.Steps, step)
		result.Declarations = append(result.Declarations, featureplan.DeclarationPlan{Subject: object.Ref,
			Strategy: strategy, Steps: []plangraph.StepID{step.ID}})
	}
	if len(contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	return result, ctx.Err()
}

// compileStep is the step that compiles a synonym a change creates or
// retargets on Oracle, in the dependent window: after the tables, views and
// routines the synonym may name are created. It reports false on SQL Server
// and for a drop.
//
// The synonym is created ahead of them, see [changePhase], and Oracle marks a
// synonym INVALID when the object it names is created after it. Measured on
// 23.26.3: CREATE SYNONYM s FOR t, then CREATE TABLE t, leaves s INVALID in
// USER_OBJECTS until a statement resolves a name through it, and monitoring
// reads an INVALID object as a failed deployment (stokaro/ptah#6911).
// ALTER SYNONYM s COMPILE makes it VALID, and on a synonym whose target does
// not exist it succeeds and leaves the synonym as it was.
//
// A whole-schema render has no such step: what it writes describes a schema,
// and the SQL schema reader reads no ALTER SYNONYM back.
func compileStep(target string, semantics identifier.Semantics, index int, change *Change) (plangraph.Step[featureplan.Operation], bool) {
	if platform.NormalizeDialect(target) != platform.Oracle || change.After == nil {
		return plangraph.Step[featureplan.Operation]{}, false
	}
	operation := &Operation{Action: Compile, Synonym: *change.After}
	return plangraph.Step[featureplan.Operation]{
		ID:          plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("synonym/%06d/%s", index, Compile)},
		Payload:     featureplan.Operation{Role: ast.StatementExtension, Payload: operation, Phase: featureplan.PhaseDependent},
		Effects:     []plangraph.Effect{{Subject: operation.Synonym.RefWith(semantics), Action: plangraph.Alter}},
		Transaction: plangraph.TransactionAllowed,
		Impact:      operation.Effect(),
	}, true
}

// planStep is the one step a valid change takes. Its effect names the synonym
// under the connection's identifier rules, see [Synonym.RefWith].
func planStep(semantics identifier.Semantics, index int, change *Change, phase featureplan.Phase) plangraph.Step[featureplan.Operation] {
	operation := &Operation{Action: Retarget}
	action := plangraph.Alter
	switch {
	case change.Before == nil:
		operation.Action, action = Create, plangraph.Create
		operation.Synonym = *change.After
	case change.After == nil:
		operation.Action, action = Drop, plangraph.Drop
		operation.Synonym = DesiredSynonym{Synonym: change.Before.Synonym}
	default:
		operation.Synonym = *change.After
	}
	return plangraph.Step[featureplan.Operation]{
		// Zero-padded, because a scheduler orders independent steps by name
		// and the statements should keep the order of the changes.
		ID:          plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("synonym/%06d/%s", index, operation.Action)},
		Payload:     featureplan.Operation{Role: ast.StatementExtension, Payload: operation, Phase: phase},
		Effects:     []plangraph.Effect{{Subject: operation.Synonym.RefWith(semantics), Action: action}},
		Transaction: plangraph.TransactionAllowed,
		Impact:      operation.Effect(),
	}
}

// ReverseService reconstructs the prior synonym from complete operands. Its
// zero value is ready for concurrent use and never reads a database.
type ReverseService struct{}

// ReverseChanges preserves input order and returns no partial result on error
// or cancellation. An added synonym is dropped, a dropped one created again
// for the target it had, and a retargeted one pointed back at that target.
func (ReverseService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return model().Reverse(ctx, request)
}

// ConvertService converts synonyms between their representations.
type ConvertService struct{}

// ConvertFeatures converts an ordered batch without mutating inputs.
func (ConvertService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return model().Convert(ctx, request)
}

// ReportService reports captured synonyms without inspecting a server. Its
// zero value is ready for concurrent use.
type ReportService struct{}

// Definitions returns independent omission labels and count metadata.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: Kind, DisplayName: "synonyms", Metrics: []schemaext.MetricDefinition{
		{Name: "synonyms", Help: "Synonyms"},
	}}}
}

// ReportValues returns one report per value. Errors and cancellation expose
// no partial report.
func (ReportService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return model().Report(ctx, request)
}
