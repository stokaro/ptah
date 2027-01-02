package mysqlsecondary

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemavalidation"
)

func checkTarget(ctx context.Context, target, stage string) error {
	if ctx == nil {
		return fmt.Errorf("%w: MySQL secondary engine %s requires a context", schemaext.ErrInvalidValue, stage)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if platform.NormalizeDialect(target) != platform.MySQL {
		return fmt.Errorf("%w: MySQL secondary engine %s on %q", ptaherr.ErrUnsupportedDialect, stage, target)
	}
	return nil
}

// ConvertService converts both facets between a declaration and an
// observation, which state the same thing. Its zero value is ready for
// concurrent use.
type ConvertService struct{}

// ConvertFeatures converts an ordered batch without mutating inputs. Invalid
// values or directions wrap schemaext.ErrInvalidValue; another target wraps
// ptaherr.ErrUnsupportedDialect. Any error returns no partial result.
func (ConvertService) ConvertFeatures(ctx context.Context, request schemaext.ConversionRequest) ([]schemaext.Value, error) {
	if err := checkTarget(ctx, request.Target, "conversion"); err != nil {
		return nil, err
	}
	var convert func(schemaext.Value) (schemaext.Value, error)
	switch {
	case request.From == schemaext.Desired && request.To == schemaext.Observed:
		convert = observed
	case request.From == schemaext.Observed && request.To == schemaext.Desired:
		convert = desired
	default:
		return nil, fmt.Errorf("%w: invalid MySQL secondary engine conversion direction", schemaext.ErrInvalidValue)
	}
	result := make([]schemaext.Value, 0, len(request.Values))
	for _, value := range request.Values {
		converted, err := convert(value)
		if err != nil {
			return nil, err
		}
		result = append(result, converted)
	}
	return result, ctx.Err()
}

// observed is the observation a read of a table created from a declaration
// reports.
func observed(value schemaext.Value) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *DesiredEngine:
		if err := ValidateDesiredEngine(typed); err != nil {
			return nil, err
		}
		return &ObservedEngine{Engine: typed.Engine}, nil
	case *DesiredColumn:
		if err := ValidateDesiredColumn(typed); err != nil {
			return nil, err
		}
		return &ObservedColumn{Excluded: typed.Excluded}, nil
	}
	return nil, fmt.Errorf("%w: unexpected desired MySQL secondary engine value %T", schemaext.ErrInvalidValue, value)
}

// desired is the declaration that keeps an observation.
func desired(value schemaext.Value) (schemaext.Value, error) {
	switch typed := value.(type) {
	case *ObservedEngine:
		if err := ValidateObservedEngine(typed); err != nil {
			return nil, err
		}
		return &DesiredEngine{Engine: typed.Engine}, nil
	case *ObservedColumn:
		if err := ValidateObservedColumn(typed); err != nil {
			return nil, err
		}
		return &DesiredColumn{Excluded: typed.Excluded}, nil
	}
	return nil, fmt.Errorf("%w: unexpected observed MySQL secondary engine value %T", schemaext.ErrInvalidValue, value)
}

// EngineCompareService compares the secondary engines of tables. Its zero
// value is ready for concurrent use.
type EngineCompareService struct{}

// CompareFacets reports a change for a table both sides hold whose
// declaration states another secondary engine than the table names, without
// regard to case. A table that states none keeps the engine it has: no source
// is taken to say that an engine it leaves out is gone. Invalid input and
// cancellation return a zero result.
func (EngineCompareService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	result, err := beginComparison(ctx, request, EngineKind, objectidentity.KindTable)
	if err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	for _, owner := range comparedOwners(request, EngineKind) {
		declared, stated, err := Engine(facetsOf(request.Desired, owner.Subject))
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		held, read, err := Engine(facetsOf(request.Current, owner.Subject))
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		switch {
		case !stated || strings.EqualFold(declared, held):
		case !read && !describes(request.Current.Coverage, owner.Subject):
			result.Undecided = append(result.Undecided, schemaext.UndecidedChange{Kind: EngineKind, Subject: owner.Subject,
				Reason: "the current source does not describe the table's MySQL secondary engine"})
		default:
			result.Changes = append(result.Changes, schemaext.FacetChange{Kind: EngineKind,
				Change: schemaext.ChangeRecord{Subject: owner.Subject, Value: &EngineChange{Before: held, After: declared}}})
		}
	}
	return result, ctx.Err()
}

// describes reports a claim that coverage knows the secondary engine of
// table, so a table it holds no engine for has none.
func describes(coverage schemaext.Coverage, table objectidentity.ID) bool {
	state := coverage.Lookup(EngineKind, table).State
	return state == schemaext.Complete || state == schemaext.Absent
}

// ColumnCompareService completes the declarations of columns the server keeps
// out of a secondary engine. Its zero value is ready for concurrent use.
type ColumnCompareService struct{}

// CompareFacets reports no change of its own: only MODIFY COLUMN with the
// whole definition changes the attribute, so the common column comparison
// plans it beside the column's other changes. Where a declaration says
// nothing about a column the server keeps out of the engine, the returned
// declaration states that it stays out, so a MODIFY COLUMN for another reason
// keeps NOT SECONDARY.
func (ColumnCompareService) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	result, err := beginComparison(ctx, request, ColumnKind, objectidentity.KindColumn)
	if err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	for _, owner := range comparedOwners(request, ColumnKind) {
		_, stated, err := Column(facetsOf(request.Desired, owner.Subject))
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		excluded, _, err := Column(facetsOf(request.Current, owner.Subject))
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if stated || !excluded {
			continue
		}
		facets, err := schemaext.NewFacets(&DesiredColumn{Excluded: true})
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		result.Desired.Records = append(result.Desired.Records, schemaext.FacetRecord{Subject: owner.Subject, Values: facets})
	}
	return result, ctx.Err()
}

// beginComparison checks a request for kind on owners of the ownerKind and
// returns the complete result that keeps its declarations.
func beginComparison(
	ctx context.Context, request schemaext.FacetComparisonRequest, kind schemaext.Kind, ownerKind objectidentity.Kind,
) (schemaext.FacetComparisonResult, error) {
	if err := checkTarget(ctx, request.Target, "comparison"); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{kind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported MySQL secondary engine comparison kinds", schemaext.ErrInvalidValue)
	}
	for _, owner := range request.Owners {
		if owner.Subject.Kind != ownerKind {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: facet %q attaches to a %s, not %s", schemaext.ErrInvalidValue, kind, ownerKind, owner.Subject)
		}
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	return result, nil
}

// comparedOwners are the owners both sides hold that the request compares
// kind on.
func comparedOwners(request schemaext.FacetComparisonRequest, kind schemaext.Kind) []schemaext.ParentState {
	return slices.DeleteFunc(slices.Clone(request.Owners), func(owner schemaext.ParentState) bool {
		return !owner.Desired || !owner.Current || !request.Includes(kind, owner.Subject)
	})
}

// facetsOf are the values state holds for subject, empty for none.
func facetsOf(state schemaext.FacetState, subject objectidentity.ID) schemaext.Facets {
	for _, record := range state.Records {
		if record.Subject.Key() == subject.Key() {
			return record.Values
		}
	}
	return schemaext.Facets{}
}

// PlanService plans a change of a surviving table's secondary engine, and
// accounts for both facets on every other table through the common table
// operations. Its zero value is ready for concurrent use.
//
// The server refuses a new engine on a table that names one (error 3889,
// measured on MySQL 8.4.13 and 26.10.0), so a replacement clears the old one
// first. Clearing runs before the table's other changes and naming an engine
// after them, because MySQL 8.0.18 refuses every other change of a table while
// it names an engine (error 3890).
type PlanService struct{}

// PlanFeatures returns complete receipts or a completed refusal with no
// usable prefix. Errors describe invalid requests or cancellation.
func (PlanService) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := checkTarget(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	result := featureplan.Result{Complete: true}
	for i, record := range request.Changes {
		contribution, plan, err := planEngineChange(request, record, i)
		if err != nil {
			return refusal(EngineChangeKind, err, new(i), nil), nil
		}
		if len(contribution.Steps) > 0 {
			result.Contributions = append(result.Contributions, contribution)
		}
		result.Changes = append(result.Changes, plan)
	}
	for i, table := range request.Tables {
		if table.Action == "" {
			continue
		}
		for _, kind := range request.ParentKinds {
			strategy, err := parentStrategy(kind, table.Action)
			if err != nil {
				return refusal(kind, err, nil, new(i)), nil
			}
			result.Parents = append(result.Parents, featureplan.ParentPlan{Subject: table.Subject, Kind: kind, Action: table.Action, Strategy: strategy})
		}
	}
	return result, ctx.Err()
}

func parentStrategy(kind schemaext.Kind, action featureplan.ParentAction) (string, error) {
	known := kind == EngineKind || kind == ColumnKind
	switch {
	case known && (action == featureplan.CreateTable || action == featureplan.RebuildTable):
		return "the table is created with the declared SECONDARY_ENGINE and NOT SECONDARY clauses, and is not loaded into the engine", nil
	case kind == EngineKind && action == featureplan.AlterTable:
		return "the table keeps the secondary engine it names unless a planned change names another", nil
	case kind == ColumnKind && action == featureplan.AlterTable:
		return "a column the plan writes again keeps NOT SECONDARY", nil
	case known && action == featureplan.DropTable:
		return "remove the secondary engine settings with the table", nil
	default:
		return "", fmt.Errorf("MySQL secondary engine has no plan for %q under parent action %q", kind, action)
	}
}

func planEngineChange(
	request featureplan.Request, record schemaext.ChangeRecord, position int,
) (plangraph.Contribution[featureplan.Operation], featureplan.ChangePlan, error) {
	contribution := plangraph.Contribution[featureplan.Operation]{Owner: Owner}
	plan := featureplan.ChangePlan{Subject: record.Subject, Kind: EngineChangeKind}
	change, ok := record.Value.(*EngineChange)
	if !ok || record.Subject.Kind != objectidentity.KindTable {
		return contribution, plan, fmt.Errorf("%w: expected a MySQL secondary engine change on a table", schemaext.ErrInvalidValue)
	}
	if err := ValidateEngineChange(change); err != nil {
		return contribution, plan, err
	}
	table := slices.IndexFunc(request.Tables, func(table featureplan.Table) bool { return table.Subject.Key() == record.Subject.Key() })
	if table >= 0 && request.Tables[table].Action != "" && request.Tables[table].Action != featureplan.AlterTable {
		return contribution, plan, fmt.Errorf("%w: a secondary engine change of %s requires a surviving table", schemaext.ErrInvalidValue, record.Subject)
	}
	// The engine is a subject of the owner's own: the host's common steps are
	// the one writer of the table.
	subject := record.Subject
	subject.Kind = objectidentity.Kind(EngineKind)
	step := func(name string, operation *SetEngine, placement plangraph.Placement) plangraph.StepID {
		id := plangraph.StepID{Owner: Owner, Name: fmt.Sprintf("secondary-engine/%d/%s", position, name)}
		contribution.Steps = append(contribution.Steps, plangraph.Step[featureplan.Operation]{
			ID: id, Payload: featureplan.Operation{Role: ast.AlterExtension, Parent: record.Subject, Payload: operation, Phase: featureplan.PhaseLifecycle},
			Effects: []plangraph.Effect{{Subject: record.Subject, Action: plangraph.Read}, {Subject: subject, Action: plangraph.Alter}},
			// A MySQL DDL statement commits whatever transaction it runs in, as
			// the common statements around it do.
			Transaction: plangraph.TransactionAllowed, Impact: operation.Effect(), Placement: placement,
		})
		plan.Steps = append(plan.Steps, id)
		return id
	}
	if change.Before != "" {
		step("clear", &SetEngine{}, plangraph.PlacementEarly)
	}
	if change.After != "" {
		set := step("set", &SetEngine{Engine: change.After}, plangraph.PlacementDefault)
		for _, cleared := range plan.Steps[:len(plan.Steps)-1] {
			contribution.Dependencies = append(contribution.Dependencies, plangraph.Dependency{Before: cleared, After: set})
		}
	}
	plan.Strategy = "change the table's secondary engine in place; the table is not loaded into the engine"
	return contribution, plan, nil
}

func refusal(kind schemaext.Kind, err error, change, parent *int) featureplan.Result {
	return featureplan.Result{Complete: true, Diagnostics: []featureplan.Diagnostic{{
		Problem: schemavalidation.Diagnostic{Code: schemavalidation.UnsupportedFeature, Kind: string(kind),
			Feature: "MySQL secondary engine planning", Message: err.Error()},
		Change: change, Parent: parent,
	}}}
}

// ReversalService reverses an [EngineChange]: the rollback names the engine
// the table had, or none. Its zero value is ready for concurrent use.
type ReversalService struct{}

// ReverseChanges returns the inverse of each change, in order, with the
// engine the forward change leaves as its predicted state. Errors and
// cancellation return no partial batch.
func (ReversalService) ReverseChanges(ctx context.Context, request schemaext.ReversalRequest) ([]schemaext.Reversal, error) {
	if err := checkTarget(ctx, request.Target, "reversal"); err != nil {
		return nil, err
	}
	result := make([]schemaext.Reversal, 0, len(request.Changes))
	for _, record := range request.Changes {
		change, ok := record.Value.(*EngineChange)
		if !ok || record.Subject.Kind != objectidentity.KindTable {
			return nil, fmt.Errorf("%w: reversal requires a MySQL secondary engine change on a table", schemaext.ErrInvalidValue)
		}
		if err := ValidateEngineChange(change); err != nil {
			return nil, err
		}
		result = append(result, schemaext.Reversal{
			Change:   schemaext.ChangeRecord{Subject: record.Subject, Value: &EngineChange{Before: change.After, After: change.Before}},
			Strategy: "name the secondary engine the table had",
			// The state of a table without an engine is stated too: a rollback
			// of a table refuses a change that predicts none.
			ForwardState: []schemaext.ProjectedValue{{Placement: schemaext.FacetPlacement, Kind: EngineKind, Value: &ObservedEngine{Engine: change.After}}},
		})
	}
	return result, ctx.Err()
}

// The metrics of both facets.
const (
	EngineMetric = "mysql_secondary_engine_tables"
	ColumnMetric = "mysql_not_secondary_columns"
)

// ReportDefinitions returns independent omission labels and count metadata.
func ReportDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{
		{Kind: EngineKind, DisplayName: "MySQL secondary engine", Metrics: []schemaext.MetricDefinition{
			{Name: EngineMetric, Help: "MySQL tables that name a secondary engine"}}},
		{Kind: ColumnKind, DisplayName: "MySQL NOT SECONDARY column", Metrics: []schemaext.MetricDefinition{
			{Name: ColumnMetric, Help: "MySQL columns kept out of a secondary engine"}}},
	}
}

// ReportService reports captured values of both facets. Its zero value is
// ready for concurrent use.
type ReportService struct{}

// ReportValues returns one report per value: a table without an engine and a
// column that is not kept out count zero. Errors and cancellation expose no
// partial report.
func (ReportService) ReportValues(ctx context.Context, request schemaext.ReportingRequest) ([]schemaext.ValueReport, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: reporting requires a context", schemaext.ErrInvalidValue)
	}
	reports := make([]schemaext.ValueReport, 0, len(request.Values))
	for _, value := range request.Values {
		stated, err := reportedValue(value, request.Representation)
		if err != nil {
			return nil, err
		}
		metric := map[schemaext.Kind]string{EngineKind: EngineMetric, ColumnKind: ColumnMetric}[value.Kind()]
		reports = append(reports, schemaext.ValueReport{Kind: value.Kind(), Counts: []schemaext.MetricCount{{Name: metric, Value: stated}}})
	}
	return reports, ctx.Err()
}

// reportedValue is what one value of representation adds to its metric.
func reportedValue(value schemaext.Value, representation schemaext.Representation) (int, error) {
	counted := map[bool]int{true: 1}
	desired := representation == schemaext.Desired
	switch typed := value.(type) {
	case *DesiredEngine:
		if desired {
			return counted[typed != nil && typed.Engine != ""], ValidateDesiredEngine(typed)
		}
	case *DesiredColumn:
		if desired {
			return counted[typed != nil && typed.Excluded], ValidateDesiredColumn(typed)
		}
	case *ObservedEngine:
		if !desired {
			return counted[typed != nil && typed.Engine != ""], ValidateObservedEngine(typed)
		}
	case *ObservedColumn:
		if !desired {
			return counted[typed != nil && typed.Excluded], ValidateObservedColumn(typed)
		}
	}
	return 0, fmt.Errorf("%w: MySQL secondary engine report has mismatched value %T for %q", schemaext.ErrInvalidValue, value, representation)
}
