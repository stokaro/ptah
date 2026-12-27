package oraclephysical

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemavalidation"
)

// Service converts, compares, plans, reverses and reports the physical
// attributes of Oracle tables and indexes. Its zero value is ready for
// concurrent use and performs no database access.
type Service struct{}

func checkTarget(ctx context.Context, target, stage string) error {
	if ctx == nil {
		return fmt.Errorf("%w: Oracle physical attributes %s requires a context", schemaext.ErrInvalidValue, stage)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if platform.NormalizeDialect(target) != platform.Oracle {
		return fmt.Errorf("%w: Oracle physical attributes %s on %q", ptaherr.ErrUnsupportedDialect, stage, target)
	}
	return nil
}

// ConvertFeatures converts an ordered batch between the desired and observed
// representations without mutating it. Any error, including cancellation,
// returns no partial result.
func (Service) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	if err := checkTarget(ctx, request.Target, "conversion"); err != nil {
		return nil, err
	}
	result := make([]schemaext.Value, 0, len(request.Values))
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch typed := value.(type) {
		case *Desired:
			if request.From != schemaext.Desired || request.To != schemaext.Observed {
				return nil, fmt.Errorf("%w: invalid Oracle physical attributes conversion direction", schemaext.ErrInvalidValue)
			}
			if err := ValidateDesired(typed); err != nil {
				return nil, err
			}
			result = append(result, &Observed{Attributes: typed.Attributes})
		case *Observed:
			if request.From != schemaext.Observed || request.To != schemaext.Desired {
				return nil, fmt.Errorf("%w: invalid Oracle physical attributes conversion direction", schemaext.ErrInvalidValue)
			}
			if err := ValidateObserved(typed); err != nil {
				return nil, err
			}
			result = append(result, &Desired{Attributes: typed.Attributes})
		default:
			return nil, fmt.Errorf("%w: unexpected Oracle physical attributes value %T", schemaext.ErrInvalidValue, value)
		}
	}
	return result, ctx.Err()
}

// CompareFacets reports a change for each table or index both sides hold
// whose attributes differ, each side's defaults filled in.
//
// A side with no value for an object holds the defaults only where its
// coverage describes the attributes: a read that looked, or an Oracle schema
// file. A source with no syntax for them, such as a Go or HCL file, says
// nothing, and the object keeps the attributes it holds. An explicit
// knowledge limit on either side is reported as undecided. Invalid input and
// cancellation return a zero result.
func (Service) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if err := checkTarget(ctx, request.Target, "comparison"); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{Kind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported Oracle physical attributes comparison kinds", schemaext.ErrInvalidValue)
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	for _, owner := range request.Owners {
		if err := ctx.Err(); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if !Holds(owner.Subject) {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: Oracle physical attributes attach to a table or an index, not %s", schemaext.ErrInvalidValue, owner.Subject)
		}
		change, undecided, err := compare(request, owner)
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if change != nil {
			result.Changes = append(result.Changes, schemaext.FacetChange{Kind: Kind, Change: schemaext.ChangeRecord{Subject: owner.Subject, Value: change}})
		}
		if undecided != "" {
			result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: Kind, Subject: owner.Subject, Reason: undecided})
		}
	}
	return result, ctx.Err()
}

func compare(request schemaext.FacetComparisonRequest, owner schemaext.ParentState) (*Change, string, error) {
	desired, declared, err := Of(facetsOf(request.Desired, owner.Subject), owner.Subject.Kind)
	if err != nil {
		return nil, "", err
	}
	current, held, err := Of(facetsOf(request.Current, owner.Subject), owner.Subject.Kind)
	if err != nil {
		return nil, "", err
	}
	if !owner.Desired || !owner.Current || !request.Includes(Kind, owner.Subject) {
		return nil, "", nil
	}
	if limited(request.Desired.Coverage, owner.Subject) {
		return nil, "the desired source could not describe the Oracle physical attributes", nil
	}
	if limited(request.Current.Coverage, owner.Subject) {
		return nil, "the Oracle physical attributes were not fully inspected", nil
	}
	if !declared && !describes(request.Desired.Coverage, owner.Subject) || !held && !describes(request.Current.Coverage, owner.Subject) {
		return nil, "", nil
	}
	if desired == current {
		return nil, "", nil
	}
	return &Change{Before: current, After: desired}, "", nil
}

// describes reports a claim that the source describes the attributes of
// subject, so an object without a value holds the defaults.
func describes(coverage schemaext.Coverage, subject objectidentity.ID) bool {
	switch coverage.Lookup(Kind, subject).State {
	case schemaext.Complete, schemaext.Absent, schemaext.Defaulted:
		return true
	default:
		return false
	}
}

// limited reports an explicit claim that the source could not describe the
// attributes of subject.
func limited(coverage schemaext.Coverage, subject objectidentity.ID) bool {
	knowledge, found := coverage.SubjectKnowledge(Kind, subject)
	return found && (knowledge.State == schemaext.Uninspected || knowledge.State == schemaext.Unrepresentable)
}

func facetsOf(state schemaext.FacetState, subject objectidentity.ID) schemaext.Facets {
	for _, record := range state.Records {
		if record.Subject.Key() == subject.Key() {
			return record.Values
		}
	}
	return schemaext.Facets{}
}

// PlanFeatures plans each change of a table that survives as `ALTER TABLE ...
// MOVE ONLINE` and of an index as `ALTER INDEX ... REBUILD ONLINE`, each with
// a note that the statement rewrites the object. An index the common plan
// drops and creates again is created with its declared attributes, so its
// change contributes nothing. On a server that rebuilds and moves offline alone
// ([capability.OfflineRebuildsOnly]) a change is refused. It accounts for the attributes of every other
// table through the common table operations: CREATE TABLE and CREATE INDEX
// write them, and DROP TABLE removes them. Invalid batches or cancellation
// return no executable prefix; a change it cannot plan is a completed
// refusal.
func (Service) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := checkTarget(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	if len(request.ParentKinds) > 0 && !slices.Equal(request.ParentKinds, []schemaext.Kind{Kind}) {
		return featureplan.Result{}, fmt.Errorf("%w: unsupported Oracle physical attributes parent kinds", schemaext.ErrInvalidValue)
	}
	result := featureplan.Result{Complete: true}
	for i, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		contribution, plan, err := planChange(request, record, i)
		if err != nil {
			return refusal(ChangeKind, err, new(i), nil), nil
		}
		if len(contribution.Steps) > 0 {
			result.Contributions = append(result.Contributions, contribution)
		}
		result.Changes = append(result.Changes, plan)
	}
	for i, table := range request.Tables {
		if table.Action == "" || len(request.ParentKinds) == 0 {
			continue
		}
		strategy, err := parentStrategy(table.Action)
		if err != nil {
			return refusal(Kind, err, nil, new(i)), nil
		}
		result.Parents = append(result.Parents, featureplan.ParentPlan{Subject: table.Subject, Kind: Kind, Action: table.Action, Strategy: strategy})
	}
	return result, ctx.Err()
}

func parentStrategy(action featureplan.ParentAction) (string, error) {
	switch action {
	case featureplan.CreateTable:
		return "CREATE TABLE and CREATE INDEX write the declared Oracle physical attributes", nil
	case featureplan.AlterTable:
		return "the table and its indexes keep the physical attributes they hold unless a planned change rewrites them", nil
	case featureplan.DropTable:
		return "remove the Oracle physical attributes with the table", nil
	case featureplan.RebuildTable:
		return "the rebuilt table and its indexes are created with their declared Oracle physical attributes", nil
	default:
		return "", fmt.Errorf("Oracle physical attributes have no plan for parent action %q", action)
	}
}

func planChange(request featureplan.Request, record schemaext.ChangeRecord, position int) (plangraph.Contribution[featureplan.Operation], featureplan.ChangePlan, error) {
	var contribution plangraph.Contribution[featureplan.Operation]
	plan := featureplan.ChangePlan{Subject: record.Subject, Kind: ChangeKind}
	change, ok := record.Value.(*Change)
	if !ok || !Holds(record.Subject) {
		return contribution, plan, fmt.Errorf("%w: expected an Oracle physical attributes change on a table or an index", schemaext.ErrInvalidValue)
	}
	if err := ValidateChange(change); err != nil {
		return contribution, plan, err
	}
	table, captured, err := capturedTable(request, record.Subject)
	if err != nil {
		return contribution, plan, err
	}
	if captured && table.Action == featureplan.RebuildTable {
		plan.Strategy = "the rebuilt table and its indexes are created with their declared physical attributes"
		return contribution, plan, nil
	}
	if record.Subject.Kind == objectidentity.KindIndex {
		recreated, err := commonRecreates(request, record.Subject)
		if err != nil {
			return contribution, plan, err
		}
		if recreated {
			plan.Strategy = "the common plan creates the index again with its declared physical attributes"
			return contribution, plan, nil
		}
	}
	if request.Capabilities.Has(capability.OfflineRebuildsOnly) {
		return contribution, plan, offlineOnly(record.Subject, change)
	}
	operation := &Reorganize{Change: *change.Copy()}
	payload := featureplan.Operation{Role: ast.AlterExtension, Payload: operation}
	var effects []plangraph.Effect
	if record.Subject.Kind == objectidentity.KindIndex {
		// An Oracle index is named in its schema, so ALTER INDEX stands
		// alone and needs no captured table.
		operation.Schema, operation.Index = record.Subject.Schema.Authored(), record.Subject.Name.Source
		payload.Role = ast.StatementExtension
		effects = []plangraph.Effect{{Subject: record.Subject, Action: plangraph.Alter}}
		plan.Strategy = "rebuild the index online with its declared physical attributes"
	} else {
		if !captured {
			return contribution, plan, fmt.Errorf("%w: an Oracle physical attributes change of %s requires captured parent state", schemaext.ErrInvalidValue, record.Subject)
		}
		attributes := table.Subject
		attributes.Kind = objectidentity.Kind(Kind)
		payload.Parent = table.Subject
		effects = []plangraph.Effect{{Subject: table.Subject, Action: plangraph.Read}, {Subject: attributes, Action: plangraph.Alter}}
		plan.Strategy = "move the table online with its declared physical attributes"
	}
	payload.Notes = []string{operation.Note()}
	contribution.Owner = Owner
	id := plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("physical-attributes/%06d", position)}
	contribution.Steps = []plangraph.Step[featureplan.Operation]{{
		ID: id, Payload: payload, Effects: effects,
		// Oracle commits each DDL statement on its own, as it commits the
		// common statements around it.
		Transaction: plangraph.TransactionAllowed, Impact: operation.Effect(),
	}}
	plan.Steps = []plangraph.StepID{id}
	return contribution, plan, nil
}

// offlineOnly refuses a change on a server that has no online form of the
// statement Ptah plans. The offline forms stop writes for as long as they run,
// and a table moved offline leaves its indexes unusable, so Ptah does not
// write them on its own.
func offlineOnly(subject objectidentity.ID, change *Change) error {
	return fmt.Errorf("%w: Oracle physical attributes of %s: the declaration gives it %s and the database holds it with %s; "+
		"Ptah changes them online alone, and this server has no online rebuild: its V$OPTION reports Online Index Build as FALSE; "+
		"declare %s, or change the object by hand",
		ptaherr.ErrUnsupportedFeature, subject.Path(), Clause(change.After), Clause(change.Before), Clause(change.Before))
}

// capturedTable finds the captured table that is subject or declares it, and
// reports whether there is one. A captured table must survive with both
// captures. A table's change requires one; an index's does not, because the
// host captures its table only when something else of the table changes too.
func capturedTable(request featureplan.Request, subject objectidentity.ID) (featureplan.Table, bool, error) {
	builder := objectidentity.NewBuilder(request.Identifiers)
	position := slices.IndexFunc(request.Tables, func(table featureplan.Table) bool {
		if subject.Kind == objectidentity.KindTable {
			return table.Subject.Key() == subject.Key()
		}
		return slices.ContainsFunc(table.Desired.Indexes, func(index schemamodel.Index) bool {
			return builder.IndexParts(table.Subject.Schema.Source, table.Subject.Name.Source, index.Name).Key() == subject.Key()
		})
	})
	if position < 0 {
		return featureplan.Table{}, false, nil
	}
	table := request.Tables[position]
	if table.Action != "" && table.Action != featureplan.AlterTable && table.Action != featureplan.RebuildTable {
		return featureplan.Table{}, false, fmt.Errorf("%w: an Oracle physical attributes change of %s requires a surviving table", schemaext.ErrInvalidValue, subject)
	}
	if !table.Desired.HasTable() || !table.Current.HasTable() {
		return featureplan.Table{}, false, fmt.Errorf("%w: an Oracle physical attributes change of %s requires both captures of its table", schemaext.ErrInvalidValue, subject)
	}
	return table, true, nil
}

// commonRecreates reports whether a common step drops the index and another
// creates it again, which writes the declared attributes. A common step that
// only drops or only creates it contradicts the comparison that found it on
// both sides.
func commonRecreates(request featureplan.Request, subject objectidentity.ID) (bool, error) {
	var dropped, created bool
	for _, step := range request.CommonSteps {
		for _, effect := range step.Effects {
			if effect.Subject.Key() != subject.Key() {
				continue
			}
			switch effect.Action {
			case plangraph.Drop:
				dropped = true
			case plangraph.Create:
				created = true
			}
		}
	}
	if dropped != created {
		return false, fmt.Errorf("%w: the common plan removes or adds %s, whose physical attributes change", schemaext.ErrInvalidValue, subject)
	}
	return dropped, nil
}

func refusal(kind schemaext.Kind, err error, change, parent *int) featureplan.Result {
	code := schemavalidation.UnsupportedFeature
	if errors.Is(err, schemaext.ErrInvalidValue) {
		code = schemavalidation.InvalidSchema
	}
	return featureplan.Result{Complete: true, Diagnostics: []featureplan.Diagnostic{{
		Problem: schemavalidation.Diagnostic{Code: code, Kind: string(kind), Feature: "Oracle physical attributes planning", Message: err.Error()},
		Change:  change, Parent: parent,
	}}}
}

// ReverseChanges returns the inverse of each change, in order, with the
// attributes the forward change leaves as its predicted state. Errors and
// cancellation return no partial batch, and no input operand is changed.
func (Service) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if err := checkTarget(ctx, request.Target, "reversal"); err != nil {
		return nil, err
	}
	result := make([]schemaext.Reversal, 0, len(request.Changes))
	for _, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		change, ok := record.Value.(*Change)
		if !ok || !Holds(record.Subject) {
			return nil, fmt.Errorf("%w: reversal requires an Oracle physical attributes change on a table or an index", schemaext.ErrInvalidValue)
		}
		inverse, err := change.Reverse()
		if err != nil {
			return nil, err
		}
		forward := schemaext.ProjectedValue{Placement: schemaext.FacetPlacement, Kind: Kind}
		if defaults, _ := Defaults(record.Subject.Kind); inverse.Before != defaults {
			forward.Value = &Observed{Attributes: inverse.Before}
		}
		result = append(result, schemaext.Reversal{
			Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: inverse},
			ForwardState: []schemaext.ProjectedValue{forward},
			Strategy:     "rewrite the object with the physical attributes it held",
		})
	}
	return result, ctx.Err()
}

// ReportDefinitions returns independent omission labels and count metadata.
func ReportDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: Kind, DisplayName: "Oracle physical attributes", Metrics: []schemaext.MetricDefinition{
		{Name: "oracle_physical_attributes", Help: "Oracle tables and indexes with PCTFREE or INITRANS other than the defaults"},
	}}}
}

// ReportValues returns one report per value. Errors and cancellation expose
// no partial report.
func (Service) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: reporting requires a context", schemaext.ErrInvalidValue)
	}
	reports := make([]schemaext.ValueReport, 0, len(request.Values))
	for _, value := range request.Values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		switch typed := value.(type) {
		case *Desired:
			err = ValidateDesired(typed)
		case *Observed:
			err = ValidateObserved(typed)
		default:
			err = fmt.Errorf("%w: unexpected Oracle physical attributes value %T", schemaext.ErrInvalidValue, value)
		}
		if err != nil {
			return nil, err
		}
		reports = append(reports, schemaext.ValueReport{Kind: Kind, Counts: []schemaext.MetricCount{{Name: "oracle_physical_attributes", Value: 1}}})
	}
	return reports, ctx.Err()
}
