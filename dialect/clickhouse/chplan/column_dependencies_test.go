package chplan_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/core/ast"
	"ptah.run/core/featureplan"
	"ptah.run/core/plangraph"
	"ptah.run/core/schemaext"
	"ptah.run/dialect/clickhouse/chdiff"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/internal/builtintest"
)

// altersColumn is a step of the host that changes the type of a column of
// events.
func altersColumn(name string) featureplan.CommonStep {
	subject := builder.Table("events")
	return featureplan.CommonStep{
		ID: plangraph.StepID{Owner: commonOwner, Name: "alter-" + name}, Parent: subject,
		Effects: []plangraph.Effect{{Subject: subject, Action: plangraph.Read}, {Subject: builder.Column("events", name), Action: plangraph.Alter}},
	}
}

// The ALTER TABLE that changes a sorting key takes over the added columns, and
// the server resolves their TTLs when it runs, so it waits for a type change of
// a column a TTL reads. The schedule is not enough to see it: a plan with no such
// dependency can still happen to have the two in this order.
func TestStoragePlanWaitsForAColumnAnAddedTTLReads(t *testing.T) {
	c := qt.New(t)
	request := storageFixture{
		after: func(v *chschema.DesiredTable) { v.OrderBy.Value = "a, u, k" },
		columns: []*ast.ColumnNode{
			{Name: "k", Type: "Int32"},
			{Name: "note", Type: "String", Facets: must.Must(schemaext.NewFacets(&chschema.DesiredColumn{TTL: "toDateTime(b) + INTERVAL 1 DAY"}))},
		},
	}.request()
	request.CommonSteps = append(request.CommonSteps, altersColumn("b"))

	result, err := builtintest.Runtime().PlanFeatures(t.Context(), request)

	c.Assert(err, qt.IsNil)
	c.Assert(result.Err(request), qt.IsNil)
	storage := result.Contributions[0].Steps[0].ID
	c.Assert(result.Contributions[0].Dependencies, qt.Contains, plangraph.Dependency{Before: altersColumn("b").ID, After: storage})
}

// The server refuses to drop a column a TTL reads, so the old TTL goes before
// the drop, and the new one is set before it too.
func TestColumnPlanTakesATTLOffBeforeTheColumnItReadsIsDropped(t *testing.T) {
	tests := []struct {
		name, after string
		columns     []*ast.ColumnNode
	}{
		{name: "a TTL that goes"},
		{name: "a TTL that moves to an added column", after: "toDateTime(k) + INTERVAL 1 DAY", columns: []*ast.ColumnNode{{Name: "k", Type: "Int32"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			request := storageFixture{after: func(*chschema.DesiredTable) {}, columns: test.columns, dropped: []string{"b"}}.request()
			request.Changes = []schemaext.ChangeRecord{{Subject: builder.Column("events", "u"), Value: &chdiff.Column{
				Before: chdiff.ColumnClauses{TTL: "toDateTime(b) + INTERVAL 1 DAY"}, After: chdiff.ColumnClauses{TTL: test.after},
			}}}

			result, err := builtintest.Runtime().PlanFeatures(t.Context(), request)

			c.Assert(err, qt.IsNil)
			c.Assert(result.Err(request), qt.IsNil)
			drop := request.CommonSteps[len(request.CommonSteps)-1].ID
			steps := result.Contributions[0].Steps
			c.Assert(result.Contributions[0].Dependencies, qt.Contains, plangraph.Dependency{Before: steps[len(steps)-1].ID, After: drop})
		})
	}
}
