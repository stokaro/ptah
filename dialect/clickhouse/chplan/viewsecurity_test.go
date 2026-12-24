package chplan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/objectidentity"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chast"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chplan"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
)

// viewSecurityRequest changes the security of one view of kind beside the given
// host steps.
func viewSecurityRequest(kind objectidentity.Kind, before *chschema.ObservedViewSecurity, after *chschema.DesiredViewSecurity, steps ...featureplan.CommonStep) featureplan.Request {
	subject := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(kind, "analytics", "totals")
	return featureplan.Request{
		Target: "clickhouse", Identifiers: identifier.ForDialect("clickhouse"),
		Changes:     []schemaext.ChangeRecord{{Subject: subject, Value: chdiff.NewViewSecurity(kind, before, after)}},
		CommonSteps: steps,
	}
}

// viewCreation is the host's CREATE OR REPLACE VIEW, which writes a changed
// plain view again.
func viewCreation() featureplan.CommonStep {
	subject := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindView, "analytics", "totals")
	return featureplan.CommonStep{ID: plangraph.StepID{Owner: "example.org/common", Name: "create"}, Effects: []plangraph.Effect{{Subject: subject, Action: plangraph.Create}}}
}

func observedSecurity(mode, definer string) *chschema.ObservedViewSecurity {
	return &chschema.ObservedViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: mode, Definer: definer}}
}

func desiredSecurity(mode, definer string) *chschema.DesiredViewSecurity {
	return &chschema.DesiredViewSecurity{ViewSecurity: chschema.ViewSecurity{Mode: mode, Definer: definer}}
}

// A view the plan keeps takes its clause from an ALTER that names it, outside a
// transaction. A plain view that loses its clause runs as INVOKER, because no
// ALTER takes a clause away.
func TestViewSecurityPlanChangesAViewInPlace(t *testing.T) {
	bob := chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}
	tests := []struct {
		name    string
		request featureplan.Request
		want    chschema.ViewSecurity
	}{
		{"a materialized view", viewSecurityRequest(objectidentity.KindMatView, nil, desiredSecurity(chschema.SecurityDefiner, "bob")), bob},
		{"a plain view", viewSecurityRequest(objectidentity.KindView, nil, desiredSecurity(chschema.SecurityDefiner, "bob")), bob},
		{
			"a plain view that states INVOKER",
			viewSecurityRequest(objectidentity.KindView, observedSecurity(chschema.SecurityNone, ""), desiredSecurity(chschema.SecurityInvoker, "")),
			chschema.ViewSecurity{Mode: chschema.SecurityInvoker},
		},
		{
			"a plain view that loses its clause", viewSecurityRequest(objectidentity.KindView, observedSecurity(chschema.SecurityNone, ""), nil),
			chschema.ViewSecurity{Mode: chschema.SecurityInvoker},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := must.Must(builtin.New()).PlanFeatures(t.Context(), test.request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Err(test.request), qt.IsNil)
			c.Assert(result.Changes, qt.HasLen, 1)
			c.Assert(result.Changes[0].Strategy, qt.Equals, "change the security of the view in place; a materialized view keeps its rows")
			c.Assert(result.Contributions, qt.HasLen, 1)
			c.Assert(result.Contributions[0].Steps, qt.HasLen, 1)
			step := result.Contributions[0].Steps[0]
			c.Assert(result.Changes[0].Steps, qt.DeepEquals, []plangraph.StepID{step.ID})
			c.Assert(step.Payload, qt.DeepEquals, featureplan.Operation{
				Role: ast.AlterExtension, Parent: test.request.Changes[0].Subject, Payload: &chast.ModifyViewSecurity{Security: test.want},
			})
			c.Assert(step.Effects, qt.DeepEquals, []plangraph.Effect{{Subject: test.request.Changes[0].Subject, Action: plangraph.Alter}})
			c.Assert(step.Transaction, qt.Equals, plangraph.TransactionForbidden)
			c.Assert(step.Impact.Impact, qt.Equals, schemaext.Behavioral)
		})
	}
}

// The common plan writes the view with its declared clause, so the owner
// accounts for the change through that statement and adds no step.
func TestViewSecurityPlanYieldsToTheCommonPlan(t *testing.T) {
	tests := []struct {
		name     string
		request  featureplan.Request
		strategy string
	}{
		{
			"a plain view written again",
			viewSecurityRequest(objectidentity.KindView, nil, desiredSecurity(chschema.SecurityInvoker, "bob"), viewCreation()),
			"the common plan writes the view again with CREATE OR REPLACE VIEW, which states the security the view is to have",
		},
		{
			"a plain view that loses its clause",
			viewSecurityRequest(objectidentity.KindView, observedSecurity(chschema.SecurityNone, ""), nil, viewCreation()),
			"the common plan writes the view again with CREATE OR REPLACE VIEW, which states the security the view is to have",
		},
		{
			"a materialized view the plan replaces",
			viewSecurityRequest(objectidentity.KindMatView, observedSecurity(chschema.SecurityNone, ""), nil, viewReplacement()...),
			"the materialized view replacement creates the view again with its declared security; the rows it held are discarded",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := (chplan.ViewSecurityService{}).PlanFeatures(t.Context(), test.request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Err(test.request), qt.IsNil)
			c.Assert(result.Contributions, qt.HasLen, 0)
			c.Assert(result.Changes, qt.HasLen, 1)
			c.Assert(result.Changes[0].Steps, qt.HasLen, 0)
			c.Assert(result.Changes[0].Strategy, qt.Equals, test.strategy)
		})
	}
}

// A change no statement of the plan makes is refused rather than counted as
// done.
func TestViewSecurityPlan_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		request featureplan.Request
		reason  string
	}{
		{
			"INVOKER on a materialized view", viewSecurityRequest(objectidentity.KindMatView, nil, desiredSecurity(chschema.SecurityInvoker, "")),
			"ClickHouse does not run a materialized view with SQL SECURITY INVOKER; declare DEFINER or NONE for materialized view analytics.totals",
		},
		{
			"INVOKER on a materialized view the plan replaces",
			viewSecurityRequest(objectidentity.KindMatView, nil, desiredSecurity(chschema.SecurityInvoker, ""), viewReplacement()...),
			"ClickHouse does not run a materialized view with SQL SECURITY INVOKER; declare DEFINER or NONE for materialized view analytics.totals",
		},
		{
			"a clause lost by a materialized view the plan keeps", viewSecurityRequest(objectidentity.KindMatView, observedSecurity(chschema.SecurityNone, ""), nil),
			"materialized view analytics.totals loses its security clause, which only replacing the view does",
		},
		{
			"a table", viewSecurityRequest(objectidentity.KindTable, nil, desiredSecurity(chschema.SecurityNone, "")),
			"expected a ClickHouse security change on a view",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			result, err := (chplan.ViewSecurityService{}).PlanFeatures(t.Context(), test.request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Contributions, qt.HasLen, 0)
			c.Assert(result.Err(test.request), qt.ErrorMatches, ".*"+test.reason+".*")
		})
	}
}

func TestViewSecurityPlanRefusesAnotherTarget(t *testing.T) {
	c := qt.New(t)
	request := viewSecurityRequest(objectidentity.KindMatView, nil, desiredSecurity(chschema.SecurityNone, ""))
	request.Target = "mysql"

	result, err := (chplan.ViewSecurityService{}).PlanFeatures(t.Context(), request)

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
	c.Assert(result, qt.DeepEquals, featureplan.Result{})
}
