package mssqlplacement

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemavalidation"
)

// Service converts, compares, plans and reverses the placement of SQL Server
// tables and indexes. Its zero value is ready for concurrent use and performs no
// database access.
type Service struct{}

func checkTarget(ctx context.Context, target, stage string) error {
	if ctx == nil {
		return fmt.Errorf("%w: SQL Server placement %s requires a context", schemaext.ErrInvalidValue, stage)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if platform.NormalizeDialect(target) != platform.SQLServer {
		return fmt.Errorf("%w: SQL Server placement %s on %q", ptaherr.ErrUnsupportedDialect, stage, target)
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
				return nil, fmt.Errorf("%w: invalid SQL Server placement conversion direction", schemaext.ErrInvalidValue)
			}
			if err := ValidateDesired(typed); err != nil {
				return nil, err
			}
			result = append(result, &Observed{Placement: typed.Placement})
		case *Observed:
			if request.From != schemaext.Observed || request.To != schemaext.Desired {
				return nil, fmt.Errorf("%w: invalid SQL Server placement conversion direction", schemaext.ErrInvalidValue)
			}
			if err := ValidateObserved(typed); err != nil {
				return nil, err
			}
			result = append(result, &Desired{Placement: typed.Placement})
		default:
			return nil, fmt.Errorf("%w: unexpected SQL Server placement value %T", schemaext.ErrInvalidValue, value)
		}
	}
	return result, ctx.Err()
}

// CompareFacets reports a change for each table or index both sides hold
// whose declared placement differs from the one the database holds. Only a
// declaration that states a placement is compared: one without a value
// leaves the object wherever the database stores it. Invalid input and
// cancellation return a zero result.
func (Service) CompareFacets(ctx context.Context, request schemaext.FacetComparisonRequest) (schemaext.FacetComparisonResult, error) {
	if err := checkTarget(ctx, request.Target, "comparison"); err != nil {
		return schemaext.FacetComparisonResult{}, err
	}
	if !slices.Equal(request.Kinds, []schemaext.Kind{Kind}) {
		return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: unsupported SQL Server placement comparison kinds", schemaext.ErrInvalidValue)
	}
	result := schemaext.FacetComparisonResult{Complete: true, Desired: request.Desired}
	result.Desired.Records = slices.Clone(result.Desired.Records)
	for _, owner := range request.Owners {
		if err := ctx.Err(); err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if !Holds(owner.Subject) {
			return schemaext.FacetComparisonResult{}, fmt.Errorf("%w: a SQL Server placement attaches to a table or an index, not %s", schemaext.ErrInvalidValue, owner.Subject)
		}
		change, err := compare(request, owner)
		if err != nil {
			return schemaext.FacetComparisonResult{}, err
		}
		if change != nil {
			result.Changes = append(result.Changes, schemaext.FacetChange{Kind: Kind, Change: schemaext.ChangeRecord{Subject: owner.Subject, Value: change}})
		}
	}
	return result, ctx.Err()
}

func compare(request schemaext.FacetComparisonRequest, owner schemaext.ParentState) (*Change, error) {
	desired, declared, err := Of(facetsOf(request.Desired, owner.Subject))
	if err != nil {
		return nil, err
	}
	current, held, err := Of(facetsOf(request.Current, owner.Subject))
	if err != nil {
		return nil, err
	}
	if !declared || !owner.Desired || !owner.Current || !request.Includes(Kind, owner.Subject) || desired.Same(current) {
		return nil, nil
	}
	// An object with no value is on PRIMARY only where the current side
	// describes placement, as a read does. A source that does not, such as
	// a schema file, says nothing about where the object is.
	if !held && !describes(request.Current.Coverage, owner.Subject) {
		return nil, nil
	}
	return &Change{Before: current, After: desired}, nil
}

// describes reports a claim that the source describes the placement of
// subject, so an object without a value is on PRIMARY.
func describes(coverage schemaext.Coverage, subject objectidentity.ID) bool {
	if knowledge, explicit := coverage.SubjectKnowledge(Kind, subject); explicit &&
		(knowledge.State == schemaext.Uninspected || knowledge.State == schemaext.Unrepresentable) {
		return false
	}
	switch coverage.Lookup(Kind, subject).State {
	case schemaext.Complete, schemaext.Absent:
		return true
	default:
		return false
	}
}

func facetsOf(state schemaext.FacetState, subject objectidentity.ID) schemaext.Facets {
	for _, record := range state.Records {
		if record.Subject.Key() == subject.Key() {
			return record.Values
		}
	}
	return schemaext.Facets{}
}

// PlanFeatures plans no statement. A change of an index the common plan
// drops and creates again, or of a table it rebuilds, is applied by the
// CREATE statement, which writes the declared placement. Any other change is
// refused by name: moving an existing table or index to another data space
// rebuilds it with every row, which Ptah does not plan. The placement of a
// table the plan creates is written by CREATE TABLE, and that of a dropped
// table goes with it. Invalid batches or cancellation return no result.
func (Service) PlanFeatures(ctx context.Context, request featureplan.Request) (featureplan.Result, error) {
	if err := checkTarget(ctx, request.Target, "planning"); err != nil {
		return featureplan.Result{}, err
	}
	if len(request.ParentKinds) > 0 && !slices.Equal(request.ParentKinds, []schemaext.Kind{Kind}) {
		return featureplan.Result{}, fmt.Errorf("%w: unsupported SQL Server placement parent kinds", schemaext.ErrInvalidValue)
	}
	result := featureplan.Result{Complete: true}
	for i, record := range request.Changes {
		if err := ctx.Err(); err != nil {
			return featureplan.Result{}, err
		}
		plan, err := planChange(request, record)
		if err != nil {
			return refusal(ChangeKind, err, new(i), nil), nil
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
		return "CREATE TABLE and CREATE INDEX write the declared placement", nil
	case featureplan.AlterTable:
		return "the table and its indexes stay on the data space they are stored on", nil
	case featureplan.DropTable:
		return "the placement goes with the table", nil
	case featureplan.RebuildTable:
		return "the rebuilt table and its indexes are created on their declared placement", nil
	default:
		return "", fmt.Errorf("SQL Server placement has no plan for parent action %q", action)
	}
}

func planChange(request featureplan.Request, record schemaext.ChangeRecord) (featureplan.ChangePlan, error) {
	plan := featureplan.ChangePlan{Subject: record.Subject, Kind: ChangeKind}
	change, ok := record.Value.(*Change)
	if !ok || !Holds(record.Subject) {
		return plan, fmt.Errorf("%w: expected a SQL Server placement change on a table or an index", schemaext.ErrInvalidValue)
	}
	if err := ValidateChange(change); err != nil {
		return plan, err
	}
	if rebuilt(request, record.Subject) {
		plan.Strategy = "the rebuilt table and its indexes are created on their declared placement"
		return plan, nil
	}
	if recreated(request, record.Subject) {
		plan.Strategy = "the common plan creates the index again on its declared placement"
		return plan, nil
	}
	return plan, fmt.Errorf("%w: SQL Server placement of %s: the declaration places it ON %s and the database holds it ON %s; "+
		"moving an existing table or index rebuilds it with every row, which Ptah does not plan, so move it by hand or declare the placement it has",
		ptaherr.ErrUnsupportedFeature, record.Subject.Path(), change.After.Spelling(), change.Before.Spelling())
}

// rebuilt reports whether the plan rebuilds the table that is subject.
func rebuilt(request featureplan.Request, subject objectidentity.ID) bool {
	return subject.Kind == objectidentity.KindTable && slices.ContainsFunc(request.Tables, func(table featureplan.Table) bool {
		return table.Subject.Key() == subject.Key() && table.Action == featureplan.RebuildTable
	})
}

// recreated reports whether a common step drops the index that is subject
// and another creates it again.
func recreated(request featureplan.Request, subject objectidentity.ID) bool {
	var dropped, created bool
	for _, step := range request.CommonSteps {
		for _, effect := range step.Effects {
			if effect.Subject.Key() != subject.Key() {
				continue
			}
			dropped = dropped || effect.Action == plangraph.Drop
			created = created || effect.Action == plangraph.Create
		}
	}
	return subject.Kind == objectidentity.KindIndex && dropped && created
}

func refusal(kind schemaext.Kind, err error, change, parent *int) featureplan.Result {
	code := schemavalidation.UnsupportedFeature
	if errors.Is(err, schemaext.ErrInvalidValue) {
		code = schemavalidation.InvalidSchema
	}
	return featureplan.Result{Complete: true, Diagnostics: []featureplan.Diagnostic{{
		Problem: schemavalidation.Diagnostic{Code: code, Kind: string(kind), Feature: "SQL Server placement planning", Message: err.Error()},
		Change:  change, Parent: parent,
	}}}
}

// ReverseChanges returns the inverse of each change, in order, with the
// placement the forward change leaves as its predicted state. Errors and
// cancellation return no partial batch.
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
			return nil, fmt.Errorf("%w: reversal requires a SQL Server placement change on a table or an index", schemaext.ErrInvalidValue)
		}
		inverse, err := change.Reverse()
		if err != nil {
			return nil, err
		}
		forward := schemaext.ProjectedValue{Placement: schemaext.FacetPlacement, Kind: Kind}
		if inverse.Before.Column != "" || !strings.EqualFold(inverse.Before.DataSpace, Primary) {
			forward.Value = &Observed{Placement: inverse.Before}
		}
		result = append(result, schemaext.Reversal{
			Change:       schemaext.ChangeRecord{Subject: record.Subject, Value: inverse},
			ForwardState: []schemaext.ProjectedValue{forward},
			Strategy:     "move the object back to the data space it was stored on",
		})
	}
	return result, ctx.Err()
}

// ReportDefinitions returns independent omission labels and count metadata.
func ReportDefinitions() []schemaext.ReportDefinition {
	return []schemaext.ReportDefinition{{Kind: Kind, DisplayName: "SQL Server placement", Metrics: []schemaext.MetricDefinition{
		{Name: "mssql_placements", Help: "SQL Server tables and indexes stored on a data space other than PRIMARY"},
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
			err = fmt.Errorf("%w: unexpected SQL Server placement value %T", schemaext.ErrInvalidValue, value)
		}
		if err != nil {
			return nil, err
		}
		reports = append(reports, schemaext.ValueReport{Kind: Kind, Counts: []schemaext.MetricCount{{Name: "mssql_placements", Value: 1}}})
	}
	return reports, ctx.Err()
}
