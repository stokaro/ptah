package providerhost

// White-box testing required: which revocations the common planner leaves to
// a drop is decided in its steps before scheduling, which only a provider
// process sees. integration/providercli covers the plan a provider renders.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/modelast"
)

// readerOn is the reader role's SELECT on object, a table or a view.
func readerOn(object string) difftypes.GrantRef {
	return difftypes.GrantRef{Role: "reader", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: object}
}

// recentQueryChange changes the query of the view main.recent.
var recentQueryChange = []difftypes.ViewDiff{{ViewName: "main.recent", PreviousBody: "SELECT id FROM items",
	Desired: schemamodel.View{Name: "main.recent", Body: "SELECT id FROM items WHERE id > 0"}}}

// totalsQueryChange changes the query of the materialized view main.totals,
// which the planner drops and creates again.
var totalsQueryChange = []difftypes.MaterializedViewDiff{{ViewName: "main.totals", Changes: map[string]string{"body": "changed"},
	Desired: schemamodel.MaterializedView{Name: "main.totals", Body: "SELECT count(*) FROM items WHERE id > 0"}}}

// removedTotals removes the materialized view main.totals.
var removedTotals = difftypes.MaterializedViewChanges{{Name: "main.totals", Body: "SELECT count(*) FROM items"}}

// commonPlannerFor is the common planner of the fixture target, with or
// without a view replaced in place.
func commonPlannerFor(inPlace bool) commonPlanner {
	return commonPlanner{target: "fixture", commonObjects: true,
		options: planext.Options{Capabilities: capability.Capabilities{}.With(capability.CreateOrReplaceView, inPlace)}}
}

// fixtureSemantics are the identifier rules the tests compare names by.
func fixtureSemantics() *identifier.Semantics {
	return &identifier.Semantics{DefaultSchema: "main", TableNames: identifier.ComparisonExact}
}

// An entry on a table, a view or a materialized view the plan drops goes with
// the object, so the plan revokes none: a table it removes, a view or a
// materialized view it removes, a materialized view it changes, and a view it
// drops to create again on a target that cannot replace one in place. A view
// replaced in place, and one the plan keeps, keep their entries, so a removed
// one is revoked there. A grant option follows the entry it belongs to.
func TestPlanCommonObjects_LeavesTheEntriesOfADroppedObjectToItsDrop(t *testing.T) {
	recentRevoke := ast.NewRevokePrivilege("reader", "TABLE", "main.recent", []string{"SELECT"})
	for _, test := range []struct {
		name    string
		inPlace bool
		diff    difftypes.SchemaDiff
		before  []ast.Node
	}{
		{name: "a removed view", diff: difftypes.SchemaDiff{ViewsRemoved: difftypes.ViewChanges{{Name: "main.recent", Body: "SELECT id FROM items"}},
			GrantsRemoved: []difftypes.GrantRef{readerOn("main.recent")}}, before: []ast.Node{ast.NewDropView("main.recent")}},
		{name: "a view dropped to create again", diff: difftypes.SchemaDiff{ViewsModified: recentQueryChange,
			GrantsRemoved: []difftypes.GrantRef{readerOn("main.recent")}}, before: []ast.Node{ast.NewDropView("main.recent")}},
		{name: "a removed table", diff: difftypes.SchemaDiff{TablesRemoved: difftypes.TableRemovals{{Name: "main.archive"}},
			GrantsRemoved: []difftypes.GrantRef{readerOn("main.archive")}}},
		{name: "a removed materialized view", diff: difftypes.SchemaDiff{MaterializedViewsRemoved: removedTotals,
			GrantsRemoved: []difftypes.GrantRef{readerOn("main.totals")}}, before: []ast.Node{ast.NewDropMaterializedView("main.totals")}},
		{name: "a materialized view dropped to create again", diff: difftypes.SchemaDiff{MaterializedViewsModified: totalsQueryChange,
			GrantsRemoved: []difftypes.GrantRef{readerOn("main.totals")}}, before: []ast.Node{ast.NewDropMaterializedView("main.totals")}},
		{name: "a grant option on a removed view", diff: difftypes.SchemaDiff{ViewsRemoved: difftypes.ViewChanges{{Name: "main.recent", Body: "SELECT id FROM items"}},
			GrantOptionsRevoked: []difftypes.GrantRef{readerOn("main.recent")}}, before: []ast.Node{ast.NewDropView("main.recent")}},
		{name: "a view replaced in place", inPlace: true, diff: difftypes.SchemaDiff{ViewsModified: recentQueryChange,
			GrantsRemoved: []difftypes.GrantRef{readerOn("main.recent")}}, before: []ast.Node{recentRevoke}},
		{name: "a kept view", diff: difftypes.SchemaDiff{TablesRemoved: difftypes.TableRemovals{{Name: "main.archive"}},
			GrantsRemoved: []difftypes.GrantRef{readerOn("main.recent")}}, before: []ast.Node{recentRevoke}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.diff.IdentifierSemantics = fixtureSemantics()

			plan, err := commonPlannerFor(test.inPlace).planCommonObjects(&test.diff)

			c.Assert(err, qt.IsNil)
			c.Assert(plan.before, qt.DeepEquals, test.before)
		})
	}
}

// A materialized view the plan drops to create again holds no entry once it
// is created, so the plan grants each entry the old one held again after the
// creation, as it does for a view. An entry the comparison removes is not
// granted again.
func TestPlanCommonObjects_GrantsARecreatedMaterializedViewItsEntriesAgain(t *testing.T) {
	c := qt.New(t)
	diff := difftypes.SchemaDiff{IdentifierSemantics: fixtureSemantics(), MaterializedViewsModified: totalsQueryChange,
		CurrentGrants: []difftypes.GrantRef{readerOn("main.totals"), {Role: "writer", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "main.totals"}},
		GrantsRemoved: []difftypes.GrantRef{{Role: "writer", Privilege: "SELECT", ObjectType: "TABLE", ObjectName: "main.totals"}}}

	plan, err := commonPlannerFor(false).planCommonObjects(&diff)

	c.Assert(err, qt.IsNil)
	c.Assert(plan.before, qt.DeepEquals, []ast.Node{ast.NewDropMaterializedView("main.totals")})
	c.Assert(plan.after, qt.DeepEquals, []ast.Node{
		modelast.FromMaterializedView(totalsQueryChange[0].Desired),
		grantNode(readerOn("main.totals"), false),
	})
}

// A grant the comparison adds on a view the plan drops to create again runs
// after the creation, so it is planned there rather than refused.
func TestPlanCommonObjects_GrantsOnAViewDroppedToCreateAgain(t *testing.T) {
	c := qt.New(t)
	diff := difftypes.SchemaDiff{IdentifierSemantics: fixtureSemantics(), ViewsModified: recentQueryChange,
		GrantsAdded: []difftypes.GrantRef{readerOn("main.recent")}}

	plan, err := commonPlannerFor(false).planCommonObjects(&diff)

	c.Assert(err, qt.IsNil)
	c.Assert(plan.before, qt.DeepEquals, []ast.Node{ast.NewDropView("main.recent")})
	c.Assert(plan.after, qt.DeepEquals, []ast.Node{modelast.FromView(recentQueryChange[0].Desired), grantNode(readerOn("main.recent"), false)})
}

// completeSemantics are the identifier rules an engine declares: every kind of
// name compared exactly, and main as the default schema. Rules that leave a
// kind out are replaced by ones with no default schema.
func completeSemantics() *identifier.Semantics {
	return &identifier.Semantics{DefaultSchema: "main", TableNames: identifier.ComparisonExact, ColumnNames: identifier.ComparisonExact,
		IndexNames: identifier.ComparisonExact, IndexNamespace: identifier.IndexNamespaceTable}
}

// A view and a materialized view the plan drops to create again are given back
// the entries the read reports, under the name the read gives them: the
// declaration may leave out the default schema. An entry whose grant option the
// plan takes back is granted without it, since the drop took the entry and no
// revocation is written.
func TestPlanCommonObjects_GrantsAgainWhatADroppedObjectHeld(t *testing.T) {
	recent := schemamodel.View{Name: "recent", Body: "SELECT id FROM items WHERE id > 0"}
	totals := schemamodel.MaterializedView{Name: "totals", Body: "SELECT count(*) FROM items WHERE id > 0"}
	view := []difftypes.ViewDiff{{ViewName: "recent", PreviousBody: "SELECT id FROM items", Desired: recent}}
	materialized := []difftypes.MaterializedViewDiff{{ViewName: "totals", PreviousBody: "SELECT count(*) FROM items", Desired: totals}}
	grantable := func(object string) difftypes.GrantRef {
		grant := readerOn(object)
		grant.WithOption = true
		return grant
	}
	for _, test := range []struct {
		name string
		diff difftypes.SchemaDiff
		want []ast.Node
	}{
		{name: "a view the declaration names without its schema", diff: difftypes.SchemaDiff{ViewsModified: view,
			CurrentGrants: []difftypes.GrantRef{readerOn("main.recent")}},
			want: []ast.Node{modelast.FromView(recent), grantNode(readerOn("main.recent"), false)}},
		{name: "an entry the plan grants under the other name", diff: difftypes.SchemaDiff{ViewsModified: view,
			CurrentGrants: []difftypes.GrantRef{readerOn("main.recent")}, GrantsAdded: []difftypes.GrantRef{readerOn("recent")}},
			want: []ast.Node{modelast.FromView(recent), grantNode(readerOn("recent"), false)}},
		{name: "a view whose entry loses its grant option", diff: difftypes.SchemaDiff{ViewsModified: view,
			CurrentGrants: []difftypes.GrantRef{grantable("main.recent")}, GrantOptionsRevoked: []difftypes.GrantRef{grantable("recent")}},
			want: []ast.Node{modelast.FromView(recent), grantNode(readerOn("main.recent"), false)}},
		{name: "a materialized view whose entry loses its grant option", diff: difftypes.SchemaDiff{MaterializedViewsModified: materialized,
			CurrentGrants: []difftypes.GrantRef{grantable("main.totals")}, GrantOptionsRevoked: []difftypes.GrantRef{grantable("main.totals")}},
			want: []ast.Node{modelast.FromMaterializedView(totals), grantNode(readerOn("main.totals"), false)}},
		{name: "a grant option the plan keeps", diff: difftypes.SchemaDiff{ViewsModified: view,
			CurrentGrants: []difftypes.GrantRef{grantable("main.recent")}},
			want: []ast.Node{modelast.FromView(recent), grantNode(readerOn("main.recent"), true)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.diff.IdentifierSemantics = completeSemantics()

			plan, err := commonPlannerFor(false).planCommonObjects(&test.diff)

			c.Assert(err, qt.IsNil)
			c.Assert(plan.after, qt.DeepEquals, test.want)
		})
	}
}

// Views and materialized views are one graph: each is created after what it
// reads and dropped before it, whichever kind the two are, and a materialized
// view that reads another one is no exception.
func TestPlanCommonObjects_OrdersBothKindsOfViewTogether(t *testing.T) {
	report := schemamodel.View{Name: "report", Body: "SELECT id FROM totals"}
	top := schemamodel.MaterializedView{Name: "a_top", Body: "SELECT id FROM main.totals"}
	totals := schemamodel.MaterializedView{Name: "totals", Body: "SELECT id FROM base"}
	base := schemamodel.View{Name: "base", Body: "SELECT id FROM items"}
	for _, test := range []struct {
		name          string
		diff          difftypes.SchemaDiff
		before, after []ast.Node
	}{
		{name: "created", diff: difftypes.SchemaDiff{ViewsAdded: difftypes.ViewChanges{report, base}, MaterializedViewsAdded: difftypes.MaterializedViewChanges{top, totals}},
			after: []ast.Node{modelast.FromView(base), modelast.FromMaterializedView(totals), modelast.FromView(report), modelast.FromMaterializedView(top)}},
		{name: "dropped", diff: difftypes.SchemaDiff{ViewsRemoved: difftypes.ViewChanges{base, report}, MaterializedViewsRemoved: difftypes.MaterializedViewChanges{totals, top}},
			before: []ast.Node{ast.NewDropView("report"), ast.NewDropMaterializedView("a_top"), ast.NewDropMaterializedView("totals"), ast.NewDropView("base")}},
		{name: "changed", diff: difftypes.SchemaDiff{MaterializedViewsModified: []difftypes.MaterializedViewDiff{
			{ViewName: "totals", PreviousBody: totals.Body, Desired: totals}, {ViewName: "a_top", PreviousBody: top.Body, Desired: top}}},
			before: []ast.Node{ast.NewDropMaterializedView("a_top"), ast.NewDropMaterializedView("totals")},
			after:  []ast.Node{modelast.FromMaterializedView(totals), modelast.FromMaterializedView(top)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			test.diff.IdentifierSemantics = completeSemantics()

			plan, err := commonPlannerFor(false).planCommonObjects(&test.diff)

			c.Assert(err, qt.IsNil)
			c.Assert(plan.before, qt.DeepEquals, test.before)
			c.Assert(plan.after, qt.DeepEquals, test.after)
		})
	}
}
