package pgaggregate

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
)

func checkTarget(ctx context.Context, target, stage string) error {
	if ctx == nil {
		return fmt.Errorf("%w: %s requires a context", schemaext.ErrInvalidValue, stage)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !supported(target) {
		return fmt.Errorf("%w: aggregate %s on %q", ptaherr.ErrUnsupportedDialect, stage, target)
	}
	return nil
}

// CompareService compares declared and read aggregates without database
// access. Its zero value is ready for concurrent use.
//
// Aggregates are matched by schema, name and argument types under the
// connection's identifier rules. A name a declaration leaves out of an
// argument is not compared, and a function or an operator written without a
// schema is the one the search path finds. An option the declaration leaves
// out has the default of CREATE AGGREGATE. An aggregate the database holds and
// a source that cannot declare one leaves out is adopted into the declaration
// rather than dropped.
type CompareService struct{}

// entry is one aggregate of a side: its identity and its value.
type entry[V any] struct {
	ref   objectidentity.ID
	value V
}

// CompareObjects returns a complete comparison, and counts the aggregates both
// sides hold, the creations and the drops. Invalid input and cancellation
// return a zero result.
func (CompareService) CompareObjects(ctx context.Context, request schemaext.ObjectComparisonRequest) (schemaext.ObjectComparisonResult, error) {
	if err := checkTarget(ctx, request.Target, "comparison"); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{Kind}) || len(request.Requests) != 0 {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: aggregate comparison takes only its own kind and no change request", schemaext.ErrInvalidValue)
	}
	desired, err := collect[*Desired](request.Identifiers, request.Desired.Objects)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	current, err := collect[*Observed](request.Identifiers, request.Current.Objects)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	result := schemaext.ObjectComparisonResult{Complete: true, Desired: request.Desired, Counts: []schemaext.ObjectCount{{Kind: ChangeKind}}}
	for _, key := range unionKeys(desired, current) {
		if err := ctx.Err(); err != nil {
			return schemaext.ObjectComparisonResult{}, err
		}
		wanted, held := desired[key], current[key]
		switch {
		case held.value == nil:
			known := request.Current.Coverage.Lookup(Kind, wanted.ref)
			if known.State != schemaext.Complete && known.State != schemaext.Absent {
				result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: Kind, Subject: wanted.ref,
					Reason: cmp.Or(known.Reason, "the aggregates of the database were not read")})
				continue
			}
			result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: wanted.ref, Value: &Change{After: wanted.value.Copy()}})
			result.Counts[0].Added++
		case wanted.value == nil && !removable(request.Desired.Coverage, held.ref):
			adopted, err := result.Desired.Objects.With(schemaext.Object{Ref: held.ref, Value: held.value.Desired()})
			if err != nil {
				return schemaext.ObjectComparisonResult{}, err
			}
			result.Desired.Objects = adopted
		case wanted.value == nil:
			result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: held.ref, Value: &Change{Before: held.value.Copy()}})
			result.Counts[0].Removed++
		default:
			result.Counts[0].Matched++
			same := sameAggregate(request.Identifiers, wanted.value, held.value)
			if same && wanted.value.Comment == held.value.Comment {
				continue
			}
			after := wanted.value.Copy()
			after.Arguments = withHeldNames(after.Arguments, held.value.Arguments)
			result.Changes = append(result.Changes, schemaext.ChangeRecord{Subject: wanted.ref, Value: &Change{
				Before: held.value.Copy(), After: after, CommentOnly: same,
				Recreate: !same && needsRecreation(request.Identifiers, wanted.value, held.value),
			}})
		}
	}
	return result, ctx.Err()
}

// removable reports whether the desired source knows the aggregate's absence:
// it can declare aggregates, so leaving one out asks for its drop.
func removable(known schemaext.Coverage, ref objectidentity.ID) bool {
	state := known.Lookup(Kind, ref).State
	return state == schemaext.Complete || state == schemaext.Absent
}

// unionKeys are the keys of both sides, ordered by the name and the argument
// types their aggregates have.
func unionKeys(desired map[objectidentity.Key]entry[*Desired], current map[objectidentity.Key]entry[*Observed]) []objectidentity.Key {
	names := make(map[objectidentity.Key]string, len(desired)+len(current))
	for key, held := range current {
		names[key] = Name(held.ref)
	}
	for key, wanted := range desired {
		names[key] = Name(wanted.ref)
	}
	keys := make([]objectidentity.Key, 0, len(names))
	for key := range names {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b objectidentity.Key) int { return cmp.Compare(names[a], names[b]) })
	return keys
}

// collect keys each aggregate of a side by the identity the connection gives
// it, so a schema and an argument type of the default schema are one whether
// they are written with it or without.
func collect[V interface {
	schemaext.Value
	comparable
}](semantics identifier.Semantics, objects schemaext.Objects) (map[objectidentity.Key]entry[V], error) {
	all, err := objects.All()
	if err != nil {
		return nil, err
	}
	values := make(map[objectidentity.Key]entry[V], len(all))
	for _, object := range all {
		if err := ValidateRef(object.Ref); err != nil {
			return nil, err
		}
		value, ok := object.Value.(V)
		var zero V
		if !ok || value == zero {
			return nil, fmt.Errorf("%w: unexpected aggregate value %T", schemaext.ErrInvalidValue, object.Value)
		}
		key := identityKey(semantics, object.Ref)
		if previous, seen := values[key]; seen {
			return nil, fmt.Errorf("%w: aggregates %s and %s are one aggregate", schemaext.ErrDuplicate, Name(previous.ref), Name(object.Ref))
		}
		values[key] = entry[V]{ref: object.Ref, value: value}
	}
	return values, nil
}

func identityKey(semantics identifier.Semantics, ref objectidentity.ID) objectidentity.Key {
	parts := ref.Signature.Values()
	types := make([]string, len(parts))
	for i, part := range parts {
		types[i] = typeKey(semantics, part.Source)
	}
	return RefWith(semantics, ref.Schema.Authored(), ref.Name.Source, strings.Join(types, ", ")).Key()
}

// PlanService plans aggregate changes and the aggregates a whole-schema render
// declares. Its zero value is ready for concurrent use.
//
// A creation or a change joins the host's default window: after the functions
// and types the aggregate uses, and before the views that may call it. A drop
// joins the window the host drops feature objects in, after the views and
// before the functions.
type PlanService struct{}

// PlanFeatures returns complete receipts. Errors describe invalid requests or
// cancellation.
func (PlanService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := checkPlanning(ctx, request.Target, request.Capabilities); err != nil {
		return featureplan.Result{}, err
	}
	if len(request.ParentKinds) != 0 {
		return featureplan.Result{}, fmt.Errorf("%w: an aggregate has no table parent to assess", schemaext.ErrInvalidValue)
	}
	if !request.Policy.Statements.Valid() {
		return featureplan.Result{}, fmt.Errorf("%w: unknown statement style %d", schemaext.ErrInvalidValue, request.Policy.Statements)
	}
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: Owner}
	result := featureplan.Result{Complete: true}
	guarded := request.Policy.Statements == featureplan.StatementStyleAnnotated
	for index, change := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		value, ok := change.Value.(*Change)
		if !ok {
			return featureplan.Result{}, fmt.Errorf("%w: expected an aggregate change, got %T", schemaext.ErrInvalidValue, change.Value)
		}
		if err := ValidateChange(value); err != nil {
			return featureplan.Result{}, err
		}
		operation, action, strategy := operationOf(change.Subject, value, guarded)
		step := planStep(index, change.Subject, operation, action)
		contribution.Dependencies = append(contribution.Dependencies, commonDependencies(request.Identifiers, request.CommonSteps, step, value)...)
		step.Effects = append(step.Effects, typeReads(request.Identifiers, request.Types.Desired, value.After)...)
		contribution.Steps = append(contribution.Steps, step)
		result.Changes = append(result.Changes, featureplan.ChangePlan{Subject: change.Subject, Kind: ChangeKind,
			Strategy: strategy, Steps: []plangraph.StepID{step.ID}})
	}
	if len(contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	return result, ctx.Err()
}

// checkPlanning refuses a target, and a release of one, that cannot create an
// aggregate. An empty set is that of a caller that resolved none.
func checkPlanning(ctx context.Context, target string, caps capability.Capabilities) error {
	if err := checkTarget(ctx, target, "planning"); err != nil {
		return err
	}
	if caps.Len() > 0 && !caps.Has(capability.UserAggregates) {
		return &ptaherr.CapabilityError{Dialect: target, Feature: string(capability.UserAggregates), Err: ptaherr.ErrUnsupportedFeature,
			Message: target + " has no CREATE AGGREGATE"}
	}
	return nil
}

// operationOf is the one operation a valid change takes, what it does to the
// aggregate, and the strategy its receipt states.
func operationOf(subject objectidentity.ID, change *Change, guarded bool) (*Operation, plangraph.Action, string) {
	operation := &Operation{Schema: subject.Schema.Authored(), Name: subject.Name.Source}
	switch {
	case change.After == nil:
		operation.Action, operation.Aggregate, operation.IfExists = Drop, *change.Before.Desired(), guarded
		return operation, plangraph.Drop, "drop the aggregate after the views that may call it and before the functions it calls"
	case change.Before == nil:
		operation.Action, operation.Aggregate, operation.Commented = Create, *change.After.Copy(), change.After.Comment != ""
		return operation, plangraph.Create, "create the aggregate after the functions it calls and before the views that may call it"
	case change.Recreate:
		operation.Action, operation.Aggregate, operation.Commented = Recreate, *change.After.Copy(), change.After.Comment != ""
		return operation, plangraph.Alter, "drop the aggregate and create it again, because the server cannot make the change in place"
	}
	operation.Aggregate = *change.After.Copy()
	operation.Commented = change.Before.Comment != change.After.Comment
	if change.CommentOnly {
		operation.Action, operation.Commented = SetComment, false
		return operation, plangraph.Alter, "change the aggregate's comment"
	}
	operation.Action = Replace
	return operation, plangraph.Alter, "replace the aggregate in place, which keeps the views and the privileges on it"
}

// planStep is the one step a change takes. Its effect names the aggregate as
// the function it is to every statement that calls it.
func planStep(index int, subject objectidentity.ID, operation *Operation, action plangraph.Action) plangraph.Step[featureplan.Operation] {
	payload := featureplan.Operation{Role: ast.StatementExtension, Payload: operation, Phase: featureplan.PhaseDefault}
	if operation.Action == Recreate {
		payload.Notes = []string{"The server cannot replace aggregate " + Name(subject) + " in place. The new aggregate belongs to the role that runs this statement."}
	}
	return plangraph.Step[featureplan.Operation]{
		// Zero-padded, because a scheduler orders independent steps by name
		// and the statements should keep the order of the changes.
		ID:          plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("aggregate/%06d/%s", index, operation.Action)},
		Payload:     payload,
		Effects:     []plangraph.Effect{{Subject: definedRoutine(subject, operation.Aggregate.Definition).ID, Action: action}},
		Transaction: plangraph.TransactionAllowed,
		Impact:      operation.Effect(),
	}
}

// routineKinds are the kinds a function an aggregate calls may have.
var routineKinds = []objectidentity.Kind{objectidentity.KindFunction, objectidentity.KindProcedure}

// typeKinds are the kinds a type an aggregate names may have, a table for its
// row type among them.
var typeKinds = []objectidentity.Kind{
	objectidentity.KindEnum, objectidentity.KindDomain, objectidentity.KindComposite, objectidentity.KindRange, objectidentity.KindTable,
}

// commonDependencies orders a step against the host's steps: after each that
// creates the aggregate's schema, or creates or changes a function or a type the
// declared aggregate names, and before each that drops the schema, or a function
// or a type the held one names. The host places the step among the rest.
func commonDependencies(
	semantics identifier.Semantics, common []featureplan.CommonStep, step plangraph.Step[featureplan.Operation], change *Change,
) []plangraph.Dependency {
	holder := step.Effects[0].Subject.Schema.Normalized
	needs := func(definition Definition, subject objectidentity.ID) bool {
		return subject.Kind == objectidentity.KindSchema && subject.Name.Normalized == holder || names(semantics, definition, subject)
	}
	var dependencies []plangraph.Dependency
	for _, host := range common {
		before, after := false, false
		for _, effect := range host.Effects {
			before = before || change.After != nil && (effect.Action == plangraph.Create || effect.Action == plangraph.Alter) &&
				needs(change.After.Definition, effect.Subject)
			after = after || change.Before != nil && effect.Action == plangraph.Drop && needs(change.Before.Definition, effect.Subject)
		}
		switch {
		case before:
			dependencies = append(dependencies, plangraph.Dependency{Before: host.ID, After: step.ID})
		case after:
			dependencies = append(dependencies, plangraph.Dependency{Before: step.ID, After: host.ID})
		}
	}
	return dependencies
}

// names reports whether the definition names subject as a function or a type.
func names(semantics identifier.Semantics, definition Definition, subject objectidentity.ID) bool {
	qualified := QualifiedName(subject)
	switch {
	case slices.Contains(routineKinds, subject.Kind):
		return slices.ContainsFunc(definition.Functions(), func(name string) bool { return sameName(semantics, name, qualified) })
	case slices.Contains(typeKinds, subject.Kind):
		return slices.ContainsFunc(definition.Types(), func(name string) bool { return sameName(semantics, elementType(name), qualified) })
	default:
		return false
	}
}

// elementType is the type an array type is of, and any other type as it is.
func elementType(name string) string {
	name = strings.TrimSpace(name)
	for strings.HasSuffix(name, "]") {
		open := strings.LastIndexByte(name, '[')
		if open < 0 {
			break
		}
		name = strings.TrimSpace(name[:open])
	}
	return name
}

// typeReads are the types an owner defines that the aggregate names, which
// orders its step after the step that creates one.
func typeReads(semantics identifier.Semantics, types []schemaext.DefinedType, declared *Desired) []plangraph.Effect {
	if declared == nil {
		return nil
	}
	var effects []plangraph.Effect
	for _, defined := range types {
		if names(semantics, declared.Definition, defined.ID) {
			effects = append(effects, plangraph.Effect{Subject: defined.ID, Action: plangraph.Read})
		}
	}
	return effects
}

// PlanDeclarations creates each declared aggregate for a whole-schema render:
// after the functions and types it names and before the views, which may call
// it.
func (PlanService) PlanDeclarations(ctx context.Context, request featureplan.DeclarationRequest) (featureplan.DeclarationResult, error) {
	if err := checkPlanning(ctx, request.Target, request.Capabilities); err != nil {
		return featureplan.DeclarationResult{}, err
	}
	result := featureplan.DeclarationResult{Complete: true}
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: Owner}
	for index, object := range request.Objects {
		if err := ctx.Err(); err != nil {
			return featureplan.DeclarationResult{}, err
		}
		declared, ok := object.Value.(*Desired)
		if !ok {
			return featureplan.DeclarationResult{}, fmt.Errorf("%w: expected a desired aggregate, got %T", schemaext.ErrInvalidValue, object.Value)
		}
		if err := ValidateDesired(declared); err != nil {
			return featureplan.DeclarationResult{}, err
		}
		change := &Change{After: declared}
		operation, action, strategy := operationOf(object.Ref, change, false)
		step := planStep(index, object.Ref, operation, action)
		step.Effects = append(step.Effects, typeReads(request.Identifiers, request.Types, declared)...)
		contribution.Steps = append(contribution.Steps, step)
		contribution.Dependencies = append(contribution.Dependencies, commonDependencies(request.Identifiers, request.CommonSteps, step, change)...)
		contribution.Dependencies = append(contribution.Dependencies, beforeViews(request.CommonSteps, step.ID)...)
		result.Declarations = append(result.Declarations, featureplan.DeclarationPlan{Subject: object.Ref,
			Strategy: strategy, Steps: []plangraph.StepID{step.ID}})
	}
	if len(contribution.Steps) > 0 {
		result.Contributions = []plangraph.Contribution[featureplan.Operation]{contribution}
	}
	return result, ctx.Err()
}

// beforeViews orders step before each host step that creates a view or a
// materialized view. A render has no window of its own for a feature object.
func beforeViews(common []featureplan.CommonStep, step plangraph.StepID) []plangraph.Dependency {
	var dependencies []plangraph.Dependency
	for _, host := range common {
		if slices.ContainsFunc(host.Effects, func(effect plangraph.Effect) bool {
			return effect.Action == plangraph.Create && (effect.Subject.Kind == objectidentity.KindView || effect.Subject.Kind == objectidentity.KindMatView)
		}) {
			dependencies = append(dependencies, plangraph.Dependency{Before: step, After: host.ID})
		}
	}
	return dependencies
}

// ReverseService reconstructs the prior aggregate from complete operands. Its
// zero value is ready for concurrent use and never reads a database.
type ReverseService struct{}

// ReverseChanges preserves input order and returns no partial result on error
// or cancellation.
func (ReverseService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if err := checkTarget(ctx, request.Target, "reversal"); err != nil {
		return nil, err
	}
	result := make([]schemaext.Reversal, 0, len(request.Changes))
	for _, change := range request.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		value, ok := change.Value.(*Change)
		if !ok {
			return nil, fmt.Errorf("%w: reversal requires an aggregate change", schemaext.ErrInvalidValue)
		}
		if err := ValidateChange(value); err != nil {
			return nil, err
		}
		reversed := &Change{After: value.Before.Desired(), Recreate: value.Recreate, CommentOnly: value.CommentOnly}
		var forward []schemaext.ProjectedValue
		if value.After != nil {
			after := value.After.Observed()
			if value.Before != nil && !value.Recreate {
				// A replacement in place keeps the result type.
				after.ResultType = value.Before.ResultType
			}
			reversed.Before = after
			// A replacement that gave an argument a name cannot be replaced by
			// the aggregate without it.
			reversed.Recreate = reversed.Recreate || value.Before != nil && takesArgumentName(value.Before.Arguments, after.Arguments)
			reversed.CommentOnly = reversed.CommentOnly && !reversed.Recreate
			forward = []schemaext.ProjectedValue{{Placement: schemaext.ObjectPlacement, Kind: Kind, Value: after.Clone()}}
		}
		result = append(result, schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: change.Subject, Value: reversed},
			ForwardState: forward, Strategy: "restore the aggregate as the read found it"})
	}
	return result, ctx.Err()
}

// ConvertService converts aggregates between their representations.
type ConvertService struct{}

// ConvertFeatures converts an ordered batch without mutating inputs.
func (ConvertService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	if err := checkTarget(ctx, request.Target, "conversion"); err != nil {
		return nil, err
	}
	result := make([]schemaext.Value, 0, len(request.Values))
	for _, value := range request.Values {
		switch value := value.(type) {
		case *Desired:
			if err := ValidateDesired(value); err != nil || request.From != schemaext.Desired || request.To != schemaext.Observed {
				return nil, cmp.Or(err, errDirection)
			}
			result = append(result, value.Observed())
		case *Observed:
			if err := ValidateObserved(value); err != nil || request.From != schemaext.Observed || request.To != schemaext.Desired {
				return nil, cmp.Or(err, errDirection)
			}
			result = append(result, value.Desired())
		default:
			return nil, fmt.Errorf("%w: expected an aggregate, got %T", schemaext.ErrInvalidValue, value)
		}
	}
	return result, ctx.Err()
}

var errDirection = fmt.Errorf("%w: invalid aggregate conversion direction", schemaext.ErrInvalidValue)

// ReportService reports captured aggregates without inspecting a server. Its
// zero value is ready for concurrent use.
type ReportService struct{}

// Definitions returns independent omission labels and count metadata.
func Definitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: Kind, DisplayName: "aggregates", Metrics: []schemaext.MetricDefinition{
		{Name: "aggregates", Help: "User-defined aggregates"},
	}}}
}

// ReportValues returns one report per value. Errors and cancellation expose
// no partial report.
func (ReportService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: reporting requires a context", schemaext.ErrInvalidValue)
	}
	reports := make([]schemaext.ValueReport, 0, len(request.Values))
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		switch value := value.(type) {
		case *Desired:
			err = ValidateDesired(value)
		case *Observed:
			err = ValidateObserved(value)
		default:
			err = fmt.Errorf("%w: unexpected aggregate value %T", schemaext.ErrInvalidValue, value)
		}
		if err != nil {
			return nil, err
		}
		reports = append(reports, schemaext.ValueReport{Kind: Kind, Counts: []schemaext.MetricCount{{Name: "aggregates", Value: 1}}})
	}
	return reports, ctx.Err()
}
