package serverobject

import (
	"context"
	"fmt"

	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
)

// Model is how an owner validates and converts the two representations of one
// kind.
type Model[D, O schemaext.Value] struct {
	Kind            Kind
	ValidateDesired func(D) error
	ValidateCurrent func(O) error
	// Observed projects a declaration as what its statement leaves, and
	// Desired captures an observation as the declaration that keeps it.
	Observed func(D) O
	Desired  func(O) D
}

// Convert converts an ordered batch without mutating inputs.
func (m Model[D, O]) Convert(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	if err := m.Kind.Check(ctx, request.Target, "conversion"); err != nil {
		return nil, err
	}
	converted := make([]schemaext.Value, 0, len(request.Values))
	for _, value := range request.Values {
		switch {
		case request.From == schemaext.Desired && request.To == schemaext.Observed:
			declared, err := checked(m.Kind, value, m.ValidateDesired)
			if err != nil {
				return nil, err
			}
			converted = append(converted, m.Observed(declared))
		case request.From == schemaext.Observed && request.To == schemaext.Desired:
			held, err := checked(m.Kind, value, m.ValidateCurrent)
			if err != nil {
				return nil, err
			}
			converted = append(converted, m.Desired(held))
		default:
			return nil, fmt.Errorf("%w: invalid %s conversion direction", schemaext.ErrInvalidValue, m.Kind.Label)
		}
	}
	return converted, ctx.Err()
}

// Report counts each value of the requested representation once under metric.
func (m Model[D, O]) Report(ctx context.Context, request schemaext.ReportingRequest, metric string) ([]schemaext.ValueReport, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: %s reporting requires a context", schemaext.ErrInvalidValue, m.Kind.Label)
	}
	reports := make([]schemaext.ValueReport, 0, len(request.Values))
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		if request.Representation == schemaext.Desired {
			_, err = checked(m.Kind, value, m.ValidateDesired)
		} else {
			_, err = checked(m.Kind, value, m.ValidateCurrent)
		}
		if err != nil {
			return nil, err
		}
		reports = append(reports, schemaext.ValueReport{Kind: m.Kind.Model, Counts: []schemaext.MetricCount{{Name: metric, Value: 1}}})
	}
	return reports, ctx.Err()
}

func checked[V schemaext.Value](k Kind, value schemaext.Value, validate func(V) error) (V, error) {
	typed, ok := value.(V)
	if !ok {
		var none V
		return none, fmt.Errorf("%w: unexpected %s value %T", schemaext.ErrInvalidValue, k.Label, value)
	}
	return typed, validate(typed)
}

// Planned is one change of a batch as its owner plans it: the steps it takes and
// the strategy its receipt states.
type Planned struct {
	Subject  objectidentity.ID
	Steps    []plangraph.Step[featureplan.Operation]
	Strategy string
}

func (p Planned) stepIDs() []plangraph.StepID {
	ids := make([]plangraph.StepID, len(p.Steps))
	for i, step := range p.Steps {
		ids[i] = step.ID
	}
	return ids
}

// Plan assembles the receipts of a batch of changes of changeKind.
func Plan(owner string, changeKind schemaext.Kind, planned []Planned, dependencies []plangraph.Dependency) featureplan.Result {
	result := featureplan.Result{Complete: true, Contributions: contributions(owner, planned, dependencies)}
	for _, change := range planned {
		result.Changes = append(result.Changes, featureplan.ChangePlan{Subject: change.Subject, Kind: changeKind,
			Strategy: change.Strategy, Steps: change.stepIDs()})
	}
	return result
}

// Declarations assembles the receipts of a whole-schema render.
func Declarations(owner string, planned []Planned, dependencies []plangraph.Dependency) featureplan.DeclarationResult {
	result := featureplan.DeclarationResult{Complete: true, Contributions: contributions(owner, planned, dependencies)}
	for _, declared := range planned {
		result.Declarations = append(result.Declarations, featureplan.DeclarationPlan{Subject: declared.Subject,
			Strategy: declared.Strategy, Steps: declared.stepIDs()})
	}
	return result
}

func contributions(owner string, planned []Planned, dependencies []plangraph.Dependency) []plangraph.Contribution[featureplan.Operation] {
	if len(planned) == 0 {
		return nil
	}
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: owner, Dependencies: dependencies}
	for _, change := range planned {
		contribution.Steps = append(contribution.Steps, change.Steps...)
	}
	return []plangraph.Contribution[featureplan.Operation]{contribution}
}
