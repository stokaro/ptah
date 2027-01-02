package ownerservice_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/featureplan"
	"ptah.run/core/plangraph"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemavalidation"
	"ptah.run/internal/ownerservice"
)

var (
	planner    = ownerservice.Planner{Feature: "gauge planning", Model: "example.org/gauge", Change: "example.org/gauge-change"}
	strategies = ownerservice.Strategies{Subject: "gauges have", Create: "create it", Alter: "keep it", Drop: "drop it"}
)

func TestOn(t *testing.T) {
	c := qt.New(t)
	mssql := ownerservice.On("gauge", "sqlserver", "oracle")

	c.Assert(mssql.Check(c.Context(), "sqlserver", "planning"), qt.IsNil)
	c.Assert(mssql.Check(c.Context(), "mssql", "planning"), qt.IsNil)
	err := mssql.Check(c.Context(), "mysql", "planning")
	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedDialect)
	c.Assert(err, qt.ErrorMatches, `.*: gauge planning on "mysql"`)
}

func TestStrategies_For(t *testing.T) {
	for action, want := range map[featureplan.ParentAction]string{
		featureplan.CreateTable: "create it", featureplan.AlterTable: "keep it", featureplan.DropTable: "drop it",
	} {
		t.Run(string(action), func(t *testing.T) {
			c := qt.New(t)
			strategy, err := strategies.For(action)
			c.Assert(err, qt.IsNil)
			c.Assert(strategy, qt.Equals, want)
		})
	}
	for _, action := range []featureplan.ParentAction{featureplan.RebuildTable, "exchange-table", ""} {
		t.Run("without a plan for "+string(action), func(t *testing.T) {
			c := qt.New(t)
			strategy, err := strategies.For(action)
			c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
			c.Assert(err, qt.ErrorMatches, `.*: gauges have no plan for parent action "`+string(action)+`"`)
			c.Assert(strategy, qt.Equals, "")
		})
	}
}

func TestPlanner_Refuse(t *testing.T) {
	c := qt.New(t)

	change := planner.RefuseChange(2, errors.New("no such gauge"))
	c.Assert(change.Complete, qt.IsTrue)
	c.Assert(change.Diagnostics, qt.DeepEquals, []featureplan.Diagnostic{{Change: new(2), Problem: schemavalidation.Diagnostic{
		Code: schemavalidation.UnsupportedFeature, Kind: "example.org/gauge-change", Feature: "gauge planning", Message: "no such gauge",
	}}})
	parent := planner.RefuseParent(0, fmt.Errorf("%w: a broken gauge", schemaext.ErrInvalidValue))
	c.Assert(parent.Diagnostics, qt.DeepEquals, []featureplan.Diagnostic{{Parent: new(0), Problem: schemavalidation.Diagnostic{
		Code: schemavalidation.InvalidSchema, Kind: "example.org/gauge", Feature: "gauge planning", Message: "invalid feature value: a broken gauge",
	}}})
}

func TestPlanner_Receipts(t *testing.T) {
	tables := []featureplan.Table{{Action: featureplan.CreateTable}, {}, {Action: featureplan.DropTable}}
	kinds := []schemaext.Kind{planner.Model}

	t.Run("one for each table the plan acts on", func(t *testing.T) {
		c := qt.New(t)
		receipts, refused := planner.Receipts(featureplan.Request{Tables: tables, ParentKinds: kinds}, strategies)
		c.Assert(refused, qt.IsNil)
		c.Assert(receipts, qt.DeepEquals, []featureplan.ParentPlan{
			{Kind: planner.Model, Action: featureplan.CreateTable, Strategy: "create it"}, {Kind: planner.Model, Action: featureplan.DropTable, Strategy: "drop it"},
		})
	})
	t.Run("none for a request without parent kinds", func(t *testing.T) {
		c := qt.New(t)
		receipts, refused := planner.Receipts(featureplan.Request{Tables: tables}, strategies)
		c.Assert(refused, qt.IsNil)
		c.Assert(receipts, qt.HasLen, 0)
	})
	t.Run("a refusal of an action without a plan", func(t *testing.T) {
		c := qt.New(t)
		receipts, refused := planner.Receipts(featureplan.Request{Tables: append(tables[:1:1], featureplan.Table{Action: featureplan.RebuildTable}), ParentKinds: kinds}, strategies)
		c.Assert(receipts, qt.HasLen, 0)
		c.Assert(refused, qt.IsNotNil)
		c.Assert(*refused.Diagnostics[0].Parent, qt.Equals, 1)
	})
}

func TestPlanner_Plan(t *testing.T) {
	records := []schemaext.ChangeRecord{{}, {}, {}}
	// The change at position 1 needs no step, and one at a refused position
	// has no plan.
	one := func(refused int) func(featureplan.Request, schemaext.ChangeRecord, int) (plangraph.Contribution[featureplan.Operation], featureplan.ChangePlan, error) {
		return func(_ featureplan.Request, _ schemaext.ChangeRecord, position int) (plangraph.Contribution[featureplan.Operation], featureplan.ChangePlan, error) {
			contribution := plangraph.Contribution[featureplan.Operation]{Steps: make([]plangraph.Step[featureplan.Operation], (position+1)%2)}
			plan := featureplan.ChangePlan{Strategy: fmt.Sprintf("change %d", position)}
			return contribution, plan, map[bool]error{true: errors.New("no plan")}[position == refused]
		}
	}
	tables := []featureplan.Table{{Action: featureplan.DropTable}}
	request := featureplan.Request{Changes: records, Tables: tables, ParentKinds: []schemaext.Kind{planner.Model}}

	t.Run("plans each change and accounts for each table", func(t *testing.T) {
		c := qt.New(t)
		result, err := planner.Plan(t.Context(), request, strategies, one(-1))
		c.Assert(err, qt.IsNil)
		c.Assert(result.Complete, qt.IsTrue)
		c.Assert(result.Changes, qt.DeepEquals, []featureplan.ChangePlan{{Strategy: "change 0"}, {Strategy: "change 1"}, {Strategy: "change 2"}})
		c.Assert(result.Contributions, qt.HasLen, 2)
		c.Assert(result.Parents, qt.DeepEquals, []featureplan.ParentPlan{{Kind: planner.Model, Action: featureplan.DropTable, Strategy: "drop it"}})
	})
	t.Run("keeps nothing of a batch with a refused change", func(t *testing.T) {
		c := qt.New(t)
		result, err := planner.Plan(t.Context(), request, strategies, one(2))
		c.Assert(err, qt.IsNil)
		c.Assert(result, qt.DeepEquals, planner.RefuseChange(2, errors.New("no plan")))
	})
	t.Run("keeps nothing of a canceled batch", func(t *testing.T) {
		c := qt.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		result, err := planner.Plan(ctx, request, strategies, one(-1))
		c.Assert(err, qt.ErrorIs, context.Canceled)
		c.Assert(result, qt.DeepEquals, featureplan.Result{})
	})
}
