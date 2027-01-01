package synonym

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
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
		return fmt.Errorf("%w: synonym %s on %q", ptaherr.ErrUnsupportedDialect, stage, target)
	}
	return nil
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
	if err := checkTarget(ctx, request.Target, "comparison"); err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{Kind}) || len(request.Requests) != 0 {
		return schemaext.ObjectComparisonResult{}, fmt.Errorf("%w: synonym comparison takes only its own kind and no change request", schemaext.ErrInvalidValue)
	}
	desired, err := collect[*DesiredSynonym](request.Target, request.Identifiers, request.Desired.Objects)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	current, err := collect[*ObservedSynonym](request.Target, request.Identifiers, request.Current.Objects)
	if err != nil {
		return schemaext.ObjectComparisonResult{}, err
	}
	unrepresentable := unrepresentableKeys(request.Identifiers, request.Current.Coverage)
	result := schemaext.ObjectComparisonResult{Complete: true, Desired: request.Desired, Counts: []schemaext.ObjectCount{{Kind: ChangeKind}}}
	keys := make([]objectidentity.Key, 0, len(desired)+len(current))
	for key := range desired {
		keys = append(keys, key)
	}
	for key := range current {
		if _, found := desired[key]; !found {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, func(a, b objectidentity.Key) int {
		x, y := label(desired, current, a), label(desired, current, b)
		return cmp.Or(cmp.Compare(x[0], y[0]), cmp.Compare(x[1], y[1]))
	})
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return schemaext.ObjectComparisonResult{}, err
		}
		wanted, held := desired[key], current[key]
		declared, observed := wanted.value, held.value
		switch {
		case observed == nil && unrepresentable[key].State == schemaext.Unrepresentable:
			result.Undecided = append(result.Undecided, schemaext.UndecidedChange{
				Kind: Kind, Subject: wanted.ref, Reason: unrepresentable[key].Reason,
			})
			// The read found the alias and could not describe it, so an add
			// would fail on the synonym the database holds.
		case observed == nil:
			result.Changes = append(result.Changes, record(wanted.ref, nil, declared))
			result.Counts[0].Added++
		case declared == nil && !removable(request.Desired.Coverage, held.ref):
			var err error
			if result.Desired.Objects, err = result.Desired.Objects.With(schemaext.Object{Ref: held.ref, Value: observed.Desired()}); err != nil {
				return schemaext.ObjectComparisonResult{}, err
			}
		case declared == nil:
			result.Changes = append(result.Changes, record(held.ref, observed, nil))
			result.Counts[0].Removed++
		default:
			result.Counts[0].Matched++
			if !SameTarget(request.Identifiers, declared.Target, observed.Target) {
				result.Changes = append(result.Changes, record(wanted.ref, observed, declared))
			}
		}
	}
	return result, ctx.Err()
}

// label orders the synonyms of a comparison: by the name without case, then by
// the name as written, so two aliases a case-sensitive collation keeps apart
// still take one order.
func label(desired map[objectidentity.Key]entry[*DesiredSynonym], current map[objectidentity.Key]entry[*ObservedSynonym], key objectidentity.Key) [2]string {
	var name string
	if synonym := desired[key].value; synonym != nil {
		name = synonym.QualifiedName()
	} else {
		name = current[key].value.QualifiedName()
	}
	return [2]string{loose(name), name}
}

func record(subject objectidentity.ID, before *ObservedSynonym, after *DesiredSynonym) schemaext.ChangeRecord {
	return schemaext.ChangeRecord{Subject: subject, Value: (&Change{Before: before, After: after}).Copy()}
}

// identityKey is a synonym's alias under the builder's identifier rules, see
// [Synonym.RefWith].
func identityKey(builder objectidentity.Builder, ref objectidentity.ID) objectidentity.Key {
	return Synonym{Schema: ref.Schema.Source, Name: ref.Name.Source}.RefWith(builder.Semantics()).Key()
}

// unrepresentableKeys is every synonym a read found and could not describe,
// such as one through an Oracle database link, keyed like [collect] keys it.
func unrepresentableKeys(semantics identifier.Semantics, coverage schemaext.Coverage) map[objectidentity.Key]schemaext.Knowledge {
	builder := objectidentity.NewBuilder(semantics)
	keys := make(map[objectidentity.Key]schemaext.Knowledge)
	for _, record := range coverage.SubjectRecords() {
		if record.Kind == Kind && record.Knowledge.State == schemaext.Unrepresentable {
			keys[identityKey(builder, record.Subject)] = record.Knowledge
		}
	}
	return keys
}

// removable reports whether the desired source knows the synonym's absence:
// it can declare synonyms, so leaving one out asks for its drop.
func removable(coverage schemaext.Coverage, ref objectidentity.ID) bool {
	switch coverage.Lookup(Kind, ref).State {
	case schemaext.Complete, schemaext.Absent:
		return true
	default:
		return false
	}
}

// entry is one object of a side: its identity and its value.
type entry[V any] struct {
	ref   objectidentity.ID
	value V
}

// collect keys each synonym of a side by its alias under the target's
// identifier rules, so an alias in the connection's default schema written
// with the schema and one written without it are one synonym, as they are on
// the server. Each entry keeps the object's own identity, which a change names.
// Two synonyms of one side that the rules make one alias are refused with
// [schemaext.ErrDuplicate]: a source may declare Syn and syn, which the
// target holds as one synonym under a case-insensitive collation.
func collect[V interface {
	schemaext.Value
	comparable
}](target string, semantics identifier.Semantics, objects schemaext.Objects) (map[objectidentity.Key]entry[V], error) {
	builder := objectidentity.NewBuilder(semantics)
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
			return nil, fmt.Errorf("%w: unexpected synonym value %T", schemaext.ErrInvalidValue, object.Value)
		}
		if declaration, isDeclared := object.Value.(*DesiredSynonym); isDeclared {
			if err := validateTarget(target, declaration.Synonym); err != nil {
				return nil, err
			}
		}
		key := identityKey(builder, object.Ref)
		if previous, seen := values[key]; seen {
			return nil, fmt.Errorf("%w: synonyms %s and %s are one synonym under the target's identifier rules",
				schemaext.ErrDuplicate, previous.ref.Path(), object.Ref.Path())
		}
		values[key] = entry[V]{ref: object.Ref, value: value}
	}
	return values, nil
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
	if err := checkTarget(ctx, request.Target, "planning"); err != nil {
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
	if err := checkTarget(ctx, request.Target, "planning"); err != nil {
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
			return nil, fmt.Errorf("%w: reversal requires a synonym change", schemaext.ErrInvalidValue)
		}
		if err := ValidateChange(value); err != nil {
			return nil, err
		}
		reversed := &Change{}
		var forward []schemaext.ProjectedValue
		if value.After != nil {
			after, err := value.After.Observed()
			if err != nil {
				return nil, err
			}
			reversed.Before = after
			forward = []schemaext.ProjectedValue{{Placement: schemaext.ObjectPlacement, Kind: Kind, Value: after.Clone()}}
		}
		if value.Before != nil {
			reversed.After = value.Before.Desired()
		}
		result = append(result, schemaext.Reversal{Change: schemaext.ChangeRecord{Subject: change.Subject, Value: reversed},
			ForwardState: forward, Strategy: "restore the synonym as the read found it"})
	}
	return result, ctx.Err()
}

// ConvertService converts synonyms between their representations.
type ConvertService struct{}

// ConvertFeatures converts an ordered batch without mutating inputs.
func (ConvertService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	if err := checkTarget(ctx, request.Target, "conversion"); err != nil {
		return nil, err
	}
	result := make([]schemaext.Value, 0, len(request.Values))
	for _, value := range request.Values {
		var converted schemaext.Value
		var err error
		switch {
		case request.From == schemaext.Desired && request.To == schemaext.Observed:
			declared, ok := value.(*DesiredSynonym)
			if !ok {
				return nil, fmt.Errorf("%w: expected a desired synonym, got %T", schemaext.ErrInvalidValue, value)
			}
			converted, err = declared.Observed()
		case request.From == schemaext.Observed && request.To == schemaext.Desired:
			observed, ok := value.(*ObservedSynonym)
			if !ok {
				return nil, fmt.Errorf("%w: expected an observed synonym, got %T", schemaext.ErrInvalidValue, value)
			}
			if err = ValidateObserved(observed); err == nil {
				converted = observed.Desired()
			}
		default:
			return nil, fmt.Errorf("%w: invalid synonym conversion direction", schemaext.ErrInvalidValue)
		}
		if err != nil {
			return nil, err
		}
		result = append(result, converted)
	}
	return result, ctx.Err()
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
		case *DesiredSynonym:
			err = ValidateDesired(value)
		case *ObservedSynonym:
			err = ValidateObserved(value)
		default:
			err = fmt.Errorf("%w: unexpected synonym value %T", schemaext.ErrInvalidValue, value)
		}
		if err != nil {
			return nil, err
		}
		reports = append(reports, schemaext.ValueReport{Kind: Kind, Counts: []schemaext.MetricCount{{Name: "synonyms", Value: 1}}})
	}
	return reports, ctx.Err()
}
