package mssqlproperty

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

// model is the extended property as [namedobject] compares, reverses, converts
// and reports it.
func model() namedobject.Model[*DesiredProperty, *ObservedProperty, *Change] {
	return namedobject.Model[*DesiredProperty, *ObservedProperty, *Change]{
		Owner: ownerservice.Owner{Label: "SQL Server extended property",
			Serves: func(target string) bool { return platform.NormalizeDialect(target) == platform.SQLServer }},
		Models: ownerservice.Models[*DesiredProperty, *ObservedProperty]{
			Noun: "extended property", ValidateDesired: ValidateDesired, ValidateObserved: ValidateObserved,
			Observed: (*DesiredProperty).Observed, Desired: (*ObservedProperty).Desired,
		},
		Kind: Kind, ChangeKind: ChangeKind, Metric: "extended_properties",
		ValidateRef: ValidateRef, Key: identityKey,
		DesiredLabel:  func(v *DesiredProperty) string { return v.Label() },
		ObservedLabel: func(v *ObservedProperty) string { return v.Label() },
		SameValue: func(_ identifier.Semantics, declared *DesiredProperty, observed *ObservedProperty) bool {
			return declared.Value == observed.Value
		},
		Duplicate: func(first, second schemaext.Object) error {
			a, _ := RefAddress(first.Ref)
			b, _ := RefAddress(second.Ref)
			return fmt.Errorf("%w: extended properties %s and %s are one property under the database collation",
				schemaext.ErrDuplicate, a.Label(), b.Label())
		},
		Change: func(observed *ObservedProperty, declared *DesiredProperty) *Change {
			return (&Change{Before: observed, After: declared}).Copy()
		},
		Operands: func(change *Change) (*ObservedProperty, *DesiredProperty, error) {
			if err := ValidateChange(change); err != nil {
				return nil, nil, err
			}
			return change.Before, change.After, nil
		},
	}
}

// CompareService compares declared and read extended properties without
// database access. Its zero value is ready for concurrent use.
//
// A property both sides hold whose value differs changes in place, since SQL
// Server updates a value with sp_updateextendedproperty and dropping and
// adding it would take it away for the length of the script. A property the
// database holds under a value type Ptah cannot write back is left exactly as
// it is, in both directions: the read records it in coverage rather than as a
// value, see [UnrepresentableValue]. A property the database holds and a source that
// cannot declare one leaves out is adopted into the declaration rather than
// dropped.
type CompareService struct{}

// CompareObjects returns a complete comparison, and counts the properties it
// compares: the ones both sides hold, the additions and the drops. A property
// it leaves alone or adopts is counted on neither side. Invalid input and
// cancellation return a zero result.
func (CompareService) CompareObjects(ctx context.Context, request schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	return model().Compare(ctx, request)
}

// identityKey is a property's identity under the target's identifier rules,
// see [Property.RefWith].
func identityKey(semantics identifier.Semantics, ref objectidentity.ID) (objectidentity.Key, bool) {
	address, ok := RefAddress(ref)
	return address.RefWith(semantics).Key(), ok
}

// PlanService plans extended property changes and the properties a
// whole-schema render declares. Its zero value is ready for concurrent use.
//
// A property is metadata nothing common reads, on an object of any family,
// so each statement joins the host's dependent window: after the tables and
// columns it names exist, and before any of them is dropped, which takes its
// properties with it. Each statement reads the table or the column the
// property is on, which orders it within that window. sp_addextendedproperty
// resolves its owner when it runs (`Cannot find the object ...`), and
// sp_dropextendedproperty after the owner is gone answers `Property cannot be
// dropped`.
type PlanService struct{}

// PlanFeatures returns complete receipts. Errors describe invalid requests or
// cancellation.
func (PlanService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := model().Check(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	if len(request.ParentKinds) != 0 {
		return featureplan.Result{}, fmt.Errorf("%w: an extended property has no table parent to assess", schemaext.ErrInvalidValue)
	}
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: Owner}
	result := featureplan.Result{Complete: true}
	for index, change := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		value, ok := change.Value.(*Change)
		if !ok {
			return featureplan.Result{}, fmt.Errorf("%w: expected an extended property change, got %T", schemaext.ErrInvalidValue, change.Value)
		}
		if err := ValidateChange(value); err != nil {
			return featureplan.Result{}, err
		}
		step := planStep(request.Identifiers, index, value, featureplan.PhaseDependent)
		contribution.Steps = append(contribution.Steps, step)
		result.Changes = append(result.Changes, featureplan.ChangePlan{Subject: change.Subject, Kind: ChangeKind,
			Strategy: "run the extended property procedure once the object it is on exists, and before that object is dropped",
			Steps:    []plangraph.StepID{step.ID}})
	}
	if len(contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	return result, ctx.Err()
}

// PlanDeclarations adds each declared property for a whole-schema render,
// after every common step: a property names a table or a column, and nothing
// the render creates reads a property.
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
		declared, ok := object.Value.(*DesiredProperty)
		if !ok || declared == nil {
			return featureplan.DeclarationResult{}, fmt.Errorf("%w: expected a desired extended property, got %T", schemaext.ErrInvalidValue, object.Value)
		}
		if err := ValidateDesired(declared); err != nil {
			return featureplan.DeclarationResult{}, err
		}
		step := planStep(request.Identifiers, index, &Change{After: declared}, featureplan.PhaseDefault)
		for _, common := range request.CommonSteps {
			contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: common.ID, After: step.ID})
		}
		contribution.Steps = append(contribution.Steps, step)
		result.Declarations = append(result.Declarations, featureplan.DeclarationPlan{Subject: object.Ref,
			Strategy: "add the extended property after the object it is on", Steps: []plangraph.StepID{step.ID}})
	}
	if len(contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	return result, ctx.Err()
}

// planStep is the one statement a valid change takes.
func planStep(semantics identifier.Semantics, index int, change *Change, phase featureplan.Phase) plangraph.Step[featureplan.Operation] {
	operation := &Operation{Action: Update}
	action := plangraph.Alter
	switch {
	case change.Before == nil:
		operation.Action, action = Add, plangraph.Create
		operation.Property = *change.After
	case change.After == nil:
		operation.Action, action = Drop, plangraph.Drop
		operation.Property = DesiredProperty{Property: change.Before.Property}
	default:
		operation.Property = *change.After
	}
	property := operation.Property.Property
	effects := []plangraph.Effect{{Subject: property.RefWith(semantics), Action: action}}
	if owner, found := ownerRef(semantics, property); found {
		effects = append(effects, plangraph.Effect{Subject: owner, Action: plangraph.Read})
	}
	return plangraph.Step[featureplan.Operation]{
		// Zero-padded, because a scheduler orders independent steps by name
		// and the statements should keep the order of the changes.
		ID:          plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("extended-property/%06d/%s", index, operation.Action)},
		Payload:     featureplan.Operation{Role: ast.StatementExtension, Payload: operation, Phase: phase},
		Effects:     effects,
		Transaction: plangraph.TransactionAllowed,
		Impact:      operation.Effect(),
	}
}

// ownerRef is the table or the column a property is on, as the host's common
// statements name it. A schema or database property names neither.
func ownerRef(semantics identifier.Semantics, property Property) (objectidentity.ID, bool) {
	builder := objectidentity.NewBuilder(semantics)
	switch {
	case property.Column != "":
		return builder.ColumnParts(property.Schema, property.Table, property.Column), true
	case property.Table != "":
		return builder.TableParts(property.Schema, property.Table), true
	default:
		return objectidentity.ID{}, false
	}
}

// ReverseService reconstructs the prior property from complete operands. Its
// zero value is ready for concurrent use and never reads a database.
type ReverseService struct{}

// ReverseChanges preserves input order and returns no partial result on error
// or cancellation. An added property is dropped, a dropped one added back
// with the value it held, and a changed one set back to that value.
func (ReverseService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	return model().Reverse(ctx, request)
}

// ConvertService converts extended properties between their representations.
type ConvertService struct{}

// ConvertFeatures converts an ordered batch without mutating inputs.
func (ConvertService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	return model().Convert(ctx, request)
}

// ReportService reports captured extended properties without inspecting a
// server. Its zero value is ready for concurrent use.
type ReportService struct{}

// Definitions returns independent omission labels and count metadata.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: Kind, DisplayName: "extended properties", Metrics: []schemaext.MetricDefinition{
		{Name: "extended_properties", Help: "SQL Server extended properties"},
	}}}
}

// ReportValues returns one report per value. Errors and cancellation expose
// no partial report.
func (ReportService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	return model().Report(ctx, request)
}
