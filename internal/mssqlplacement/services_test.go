package mssqlplacement_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemaext"
	"ptah.run/internal/mssqlplacement"
)

var semantics = identifier.ForDialect(platform.SQLServer)

// indexMove is a request to plan the move of index ix_t_a from PRIMARY onto
// partition scheme ps by column a, with the common steps and tables given.
func indexMove(steps ...featureplan.CommonStep) featureplan.Request {
	index := objectidentity.NewBuilder(semantics).IndexParts("dbo", "t", "ix_t_a")
	return featureplan.Request{Target: platform.SQLServer, Identifiers: semantics, CommonSteps: steps,
		Changes: []schemaext.ChangeRecord{{Subject: index, Value: &mssqlplacement.Change{
			Before: mssqlplacement.Placement{DataSpace: mssqlplacement.Primary}, After: mssqlplacement.Placement{DataSpace: "ps", Column: "a"},
		}}},
	}
}

func indexStep(name string, action plangraph.Action) featureplan.CommonStep {
	index := indexMove().Changes[0].Subject
	return featureplan.CommonStep{ID: plangraph.StepID{Owner: "common", Name: name}, Effects: []plangraph.Effect{{Subject: index, Action: action}}}
}

// TestPlanFeatures_HappyPath leaves a move to the common plan where it
// creates the object again: an index it drops and creates, or a table it
// rebuilds. The CREATE statement writes the declared placement.
func TestPlanFeatures_HappyPath(t *testing.T) {
	table := objectidentity.NewBuilder(semantics).TableParts("dbo", "t")
	rebuilt := indexMove()
	rebuilt.Changes[0].Subject = table
	rebuilt.Tables = []featureplan.Table{{Subject: table, Action: featureplan.RebuildTable}}
	tests := []struct {
		name    string
		request featureplan.Request
	}{
		{name: "a recreated index", request: indexMove(indexStep("drop", plangraph.Drop), indexStep("create", plangraph.Create))},
		{name: "a rebuilt table", request: rebuilt},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, err := (mssqlplacement.Service{}).PlanFeatures(t.Context(), test.request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Err(test.request), qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 1)
			c.Assert(result.Contributions, qt.HasLen, 0)
		})
	}
}

// TestPlanFeatures_FailurePath refuses a move of an object the common plan
// keeps, by name, as a completed result.
func TestPlanFeatures_FailurePath(t *testing.T) {
	c := qt.New(t)
	request := indexMove(indexStep("create", plangraph.Create))

	result, err := (mssqlplacement.Service{}).PlanFeatures(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Err(request), qt.ErrorMatches,
		`(?s).*SQL Server placement of dbo\.t\.ix_t_a: the declaration places it ON ps\(a\) and the database holds it ON PRIMARY; moving an existing table or index rebuilds it with every row.*`)
	c.Assert(result.Contributions, qt.HasLen, 0)
}

// placementState is a facet state holding placement of the table dbo.t, if
// any, with the coverage given.
func placementState(c *qt.C, representation schemaext.Representation, coverage schemaext.Coverage, placement *mssqlplacement.Placement) schemaext.FacetState {
	c.Helper()
	table := objectidentity.NewBuilder(semantics).TableParts("dbo", "t")
	state := schemaext.FacetState{Coverage: coverage, Records: []schemaext.FacetRecord{{Subject: table}}}
	for _, held := range slices.DeleteFunc([]*mssqlplacement.Placement{placement}, func(p *mssqlplacement.Placement) bool { return p == nil }) {
		var value schemaext.Value = &mssqlplacement.Desired{Placement: *held}
		if representation == schemaext.Observed {
			value = &mssqlplacement.Observed{Placement: *held}
		}
		facets, err := schemaext.NewFacets(value)
		c.Assert(err, qt.IsNil)
		state.Records[0].Values = facets
	}
	return state
}

// described is the coverage of a source that describes placement.
func described(c *qt.C, representation schemaext.Representation) schemaext.Coverage {
	c.Helper()
	coverage, err := mssqlplacement.Coverage(representation, schemaext.Knowledge{State: schemaext.Complete}, nil)
	c.Assert(err, qt.IsNil)
	return coverage
}

func compareRequest(desired, current schemaext.FacetState) schemaext.FacetComparisonRequest {
	table := objectidentity.NewBuilder(semantics).TableParts("dbo", "t")
	return schemaext.FacetComparisonRequest{Target: platform.SQLServer, Kinds: []schemaext.Kind{mssqlplacement.Kind},
		Owners:  []schemaext.ParentState{{Subject: table, Desired: true, Current: true}},
		Desired: desired, Current: current}
}

// TestCompareFacets_ReportsAMove reports a declared placement the database
// does not hold, including a table on PRIMARY, which a read leaves without a
// value.
func TestCompareFacets_ReportsAMove(t *testing.T) {
	tests := []struct {
		name    string
		current *mssqlplacement.Placement
		before  mssqlplacement.Placement
	}{
		{name: "another filegroup", current: &mssqlplacement.Placement{DataSpace: "fg_cold"}, before: mssqlplacement.Placement{DataSpace: "fg_cold"}},
		{name: "primary", before: mssqlplacement.Placement{DataSpace: mssqlplacement.Primary}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := compareRequest(placementState(c, schemaext.Desired, described(c, schemaext.Desired), &mssqlplacement.Placement{DataSpace: "fg_hot"}),
				placementState(c, schemaext.Observed, described(c, schemaext.Observed), test.current))
			result, err := (mssqlplacement.Service{}).CompareFacets(t.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 1)
			c.Assert(result.Changes[0].Change.Value, qt.DeepEquals,
				&mssqlplacement.Change{Before: test.before, After: mssqlplacement.Placement{DataSpace: "fg_hot"}})
		})
	}
}

// TestCompareFacets_ReportsNothing leaves an object where it is when the
// declaration states no placement, when the database holds the declared one
// in another case, and when the current side does not describe placement.
func TestCompareFacets_ReportsNothing(t *testing.T) {
	outer := qt.New(t)
	tests := []struct {
		name             string
		desired, current *mssqlplacement.Placement
		coverage         schemaext.Coverage
	}{
		{name: "undeclared", current: &mssqlplacement.Placement{DataSpace: "fg_hot"}, coverage: described(outer, schemaext.Observed)},
		{name: "same", desired: &mssqlplacement.Placement{DataSpace: "FG_HOT"}, current: &mssqlplacement.Placement{DataSpace: "fg_hot"},
			coverage: described(outer, schemaext.Observed)},
		{name: "not described", desired: &mssqlplacement.Placement{DataSpace: "fg_hot"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := compareRequest(placementState(c, schemaext.Desired, described(c, schemaext.Desired), test.desired),
				placementState(c, schemaext.Observed, test.coverage, test.current))
			result, err := (mssqlplacement.Service{}).CompareFacets(t.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 0)
		})
	}
}
