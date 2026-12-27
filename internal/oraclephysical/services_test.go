package oraclephysical_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/internal/oraclephysical"
)

// indexChange is a request to plan a change of the index pa_t_name's
// INITRANS from 3 to 5, with the common steps given.
func indexChange(steps ...featureplan.CommonStep) featureplan.Request {
	semantics := identifier.ForDialect(platform.Oracle)
	index := objectidentity.NewBuilder(semantics).IndexParts("", "pa_t", "pa_t_name")
	return featureplan.Request{Target: platform.Oracle, Identifiers: semantics, CommonSteps: steps,
		Changes: []schemaext.ChangeRecord{{Subject: index, Value: &oraclephysical.Change{
			Before: oraclephysical.Attributes{PctFree: 15, IniTrans: 3}, After: oraclephysical.Attributes{PctFree: 15, IniTrans: 5},
		}}},
	}
}

// commonStep is a common step with one effect of action on the index.
func commonStep(name string, action plangraph.Action) featureplan.CommonStep {
	index := indexChange().Changes[0].Subject
	return featureplan.CommonStep{ID: plangraph.StepID{Owner: "common", Name: name}, Effects: []plangraph.Effect{{Subject: index, Action: action}}}
}

// TestPlanFeatures_HappyPath plans an index's change as a statement of its
// own, which needs no captured table, and leaves it to the common plan where
// that plan drops the index and creates it again.
func TestPlanFeatures_HappyPath(t *testing.T) {
	tests := []struct {
		name  string
		steps []featureplan.CommonStep
		want  int
	}{
		{name: "a rebuild", want: 1},
		{name: "a recreated index", steps: []featureplan.CommonStep{commonStep("drop", plangraph.Drop), commonStep("create", plangraph.Create)}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := indexChange(test.steps...)
			result, err := (oraclephysical.Service{}).PlanFeatures(t.Context(), request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Err(request), qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 1)
			c.Assert(result.Contributions, qt.HasLen, test.want)
		})
	}
}

// TestPlanFeatures_IndexStatement pins the operation an index's change
// writes: a standalone statement naming the index, with its note.
func TestPlanFeatures_IndexStatement(t *testing.T) {
	c := qt.New(t)
	request := indexChange()
	result, err := (oraclephysical.Service{}).PlanFeatures(t.Context(), request)
	c.Assert(err, qt.IsNil)
	step := result.Contributions[0].Steps[0]
	c.Assert(step.Payload.Payload, qt.DeepEquals, &oraclephysical.Reorganize{Index: "pa_t_name", Change: *request.Changes[0].Value.(*oraclephysical.Change)})
	c.Assert(step.Payload.Parent, qt.DeepEquals, objectidentity.ID{})
	c.Assert(step.Payload.Notes, qt.HasLen, 1)
	c.Assert(step.Effects, qt.DeepEquals, []plangraph.Effect{{Subject: request.Changes[0].Subject, Action: plangraph.Alter}})
}

// TestPlanFeatures_FailurePath refuses, as a completed result, a change the
// common plan contradicts and a table's change with no captured table.
func TestPlanFeatures_FailurePath(t *testing.T) {
	table := indexChange()
	table.Changes[0].Subject = objectidentity.NewBuilder(table.Identifiers).TableParts("", "pa_t")
	tests := []struct {
		name    string
		request featureplan.Request
	}{
		{name: "the common plan only drops the index", request: indexChange(commonStep("drop", plangraph.Drop))},
		{name: "the common plan only creates the index", request: indexChange(commonStep("create", plangraph.Create))},
		{name: "a table with no captured state", request: table},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			result, err := (oraclephysical.Service{}).PlanFeatures(t.Context(), test.request)
			c.Assert(err, qt.IsNil)
			c.Assert(result.Err(test.request), qt.ErrorIs, ptaherr.ErrInvalidSchemaDiff)
			c.Assert(result.Contributions, qt.HasLen, 0)
		})
	}
}

// TestPlanFeatures_AServerWithoutOnlineRebuilds refuses a change on a server
// that rebuilds an index offline alone, before any statement runs, and names
// the values that plan nothing. An index the common plan creates again needs no
// rebuild.
func TestPlanFeatures_AServerWithoutOnlineRebuilds(t *testing.T) {
	c := qt.New(t)
	refused, recreated := indexChange(), indexChange(commonStep("drop", plangraph.Drop), commonStep("create", plangraph.Create))
	refused.Capabilities = capability.Oracle23().With(capability.OfflineRebuildsOnly, true)
	recreated.Capabilities = refused.Capabilities

	result, err := (oraclephysical.Service{}).PlanFeatures(t.Context(), refused)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Err(refused), qt.ErrorMatches, ".*Oracle physical attributes of pa_t_name: the declaration gives it PCTFREE 15 INITRANS 5 "+
		"and the database holds it with PCTFREE 15 INITRANS 3; .* V\\$OPTION reports Online Index Build as FALSE; declare PCTFREE 15 INITRANS 3, or change the object by hand")
	c.Assert(result.Contributions, qt.HasLen, 0)

	result, err = (oraclephysical.Service{}).PlanFeatures(t.Context(), recreated)
	c.Assert(err, qt.IsNil)
	c.Assert(result.Err(recreated), qt.IsNil)
	c.Assert(result.Contributions, qt.HasLen, 0)
}

// TestServices_RefuseAnotherTarget refuses every stage on a target other than
// Oracle.
func TestServices_RefuseAnotherTarget(t *testing.T) {
	c := qt.New(t)
	request := indexChange()
	request.Target = platform.Postgres
	result, err := (oraclephysical.Service{}).PlanFeatures(t.Context(), request)
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
	c.Assert(result.Contributions, qt.HasLen, 0)
	compared, err := (oraclephysical.Service{}).CompareFacets(t.Context(), schemaext.FacetComparisonRequest{Target: platform.Postgres, Kinds: []schemaext.Kind{oraclephysical.Kind}})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
	c.Assert(compared.Changes, qt.HasLen, 0)
	reversed, err := (oraclephysical.Service{}).ReverseChanges(t.Context(), schemaext.ReversalRequest{Target: platform.Postgres})
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
	c.Assert(reversed, qt.IsNil)
}
