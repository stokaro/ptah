package featuretests_test

import (
	"slices"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/objectidentity"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/core/ptaherr"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dialect/clickhouse/chschema"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

var (
	bobsView = chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "bob"}
	openView = chschema.ViewSecurity{Mode: chschema.SecurityNone}
)

func desiredSecurity(security chschema.ViewSecurity) schemaext.Facets {
	return must.Must(must.Must(schemaext.NewFacets(&chschema.DesiredViewSecurity{ViewSecurity: security})).WithTargetScope(chschema.ViewSecurityKind, "clickhouse"))
}

func observedSecurity(security chschema.ViewSecurity) schemaext.Facets {
	return must.Must(must.Must(schemaext.NewFacets(&chschema.ObservedViewSecurity{ViewSecurity: security})).WithTargetScope(chschema.ViewSecurityKind, "clickhouse"))
}

// heldViews is a ClickHouse database with a plain view and a materialized view,
// read in full except for subjects.
func heldViews(plain, materialized schemaext.Facets, subjects ...schemaext.SubjectCoverage) *catalog.Database {
	return &catalog.Database{
		Views:           []catalog.View{{Name: "v", Body: "SELECT 1 AS c", Facets: plain}},
		MatViews:        []catalog.MaterializedView{{Name: "mv", Body: "SELECT 1 AS c", Facets: materialized}},
		FeatureCoverage: must.Must(chschema.ViewSecurityCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, subjects)),
	}
}

func declaredViews(plain, materialized string, plainFacets, materializedFacets schemaext.Facets) *schemamodel.Database {
	return &schemamodel.Database{
		Views:             []schemamodel.View{{Name: "v", Body: plain, Facets: plainFacets}},
		MaterializedViews: []schemamodel.MaterializedView{{Name: "mv", Body: materialized, Facets: materializedFacets}},
	}
}

// probes is the part of a plan that asks the server about each of clauses.
func probes(clauses ...string) string {
	text := "-- The server refuses a view if a privilege for its SQL SECURITY clause is missing. " +
		"The probe asks for it ahead of the first DROP, so a refusal leaves every view in place.\n"
	for _, clause := range clauses {
		text += "DROP VIEW IF EXISTS `_ptah_view_security_probe`;\nCREATE VIEW `_ptah_view_security_probe` " + clause + " AS SELECT 1 AS probe;\nDROP VIEW IF EXISTS `_ptah_view_security_probe`;\n"
	}
	return text
}

// plannedViews returns the statements that take current to desired and back.
func plannedViews(c *qt.C, desired *schemamodel.Database, current *catalog.Database) (up, down string) {
	c.Helper()
	runtime := builtintest.Runtime()
	caps := capability.ForDialect("clickhouse")
	diff, err := schemadiff.CompareWithDatabaseInfo(c.Context(), desired, current, catalog.ServerInfo{Dialect: "clickhouse", Capabilities: caps}, nil, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: "clickhouse", Capabilities: caps,
	})
	c.Assert(err, qt.IsNil)
	up, err = builtin.RenderSQL("clickhouse", plan.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	down, err = builtin.RenderSQL("clickhouse", plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	return up, down
}

// A plain view and a table go in one migration. The read and the capture of the
// removed table make claims about the same table, one named without the database
// and one bound to it, and the rollback keeps the captured one.
func TestPlanBidirectionalSchemaDiff_RemovesAViewBesideATable(t *testing.T) {
	c := qt.New(t)
	database := identifier.ForDialect("clickhouse")
	database.DefaultSchema = "app"
	runtime, caps := builtintest.Runtime(), capability.ForDialect("clickhouse")
	current, err := goschematodb.ToDBSchema(t.Context(), declaration(c, "tenant"), "clickhouse", runtime)
	c.Assert(err, qt.IsNil)
	claimed := must.Must(chschema.RowPolicyCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, []schemaext.SubjectCoverage{
		{Kind: chschema.RowPolicyKind, Subject: ordersTable(), Knowledge: schemaext.Knowledge{State: schemaext.Complete}},
	}))
	secured := must.Must(chschema.ViewSecurityCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil))
	current.FeatureCoverage = replacedCoverage(c, current.FeatureCoverage, claimed, secured)
	current.Views = []catalog.View{{Name: "v", Body: "SELECT 1 AS c", Facets: observedSecurity(bobsView)}}
	desired := &schemamodel.Database{}

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), desired, current,
		catalog.ServerInfo{Dialect: "clickhouse", Capabilities: caps, IdentifierSemantics: database}, nil, runtime)
	c.Assert(err, qt.IsNil)
	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: "clickhouse", Capabilities: caps,
	})

	c.Assert(err, qt.IsNil)
	down, err := builtin.RenderSQL("clickhouse", plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	c.Assert(down, qt.Contains, "CREATE TABLE `orders`")
	c.Assert(down, qt.Contains, "CREATE VIEW `v` DEFINER = `bob` SQL SECURITY DEFINER AS\nSELECT 1 AS c")
}

// replacedCoverage is held with the claims of each of claims in place of what
// held says about the same model.
func replacedCoverage(c *qt.C, held schemaext.Coverage, claims ...schemaext.Coverage) schemaext.Coverage {
	c.Helper()
	records, subjects := held.KindRecords(), held.SubjectRecords()
	for _, claim := range claims {
		for _, record := range claim.KindRecords() {
			records = slices.DeleteFunc(records, func(other schemaext.KindCoverage) bool { return other.Model.Kind == record.Model.Kind })
			records = append(records, record)
		}
		subjects = append(subjects, claim.SubjectRecords()...)
	}
	coverage, err := schemaext.NewCoverage(schemaext.Observed, records, subjects)
	c.Assert(err, qt.IsNil)
	return coverage
}

// A change of the clause alone alters both views in place. The rollback gives
// each view the clause it had. A plain view that had none runs as INVOKER, and a
// materialized view that had none keeps the new clause.
func TestPlanBidirectionalSchemaDiff_ChangesTheSecurityOfViews(t *testing.T) {
	const body = "SELECT 1 AS c"
	tests := []struct {
		name             string
		current          *catalog.Database
		plain, stored    chschema.ViewSecurity
		wantUp, wantDown string
	}{
		{
			name: "another clause", current: heldViews(observedSecurity(bobsView), observedSecurity(bobsView)), plain: openView, stored: openView,
			wantUp: "ALTER TABLE `v` MODIFY SQL SECURITY NONE;\nALTER TABLE `mv` MODIFY SQL SECURITY NONE;\n",
			wantDown: "-- Rollback of \"view v\": \"give the view back the security it had\".\n" +
				"-- Rollback of \"materialized view mv\": \"give the view back the security it had\".\n" +
				"ALTER TABLE `v` MODIFY DEFINER = `bob` SQL SECURITY DEFINER;\n" +
				"ALTER TABLE `mv` MODIFY DEFINER = `bob` SQL SECURITY DEFINER;\n",
		},
		{
			name: "a first clause", current: heldViews(schemaext.Facets{}, schemaext.Facets{}), plain: bobsView, stored: openView,
			wantUp: "ALTER TABLE `v` MODIFY DEFINER = `bob` SQL SECURITY DEFINER;\nALTER TABLE `mv` MODIFY SQL SECURITY NONE;\n",
			wantDown: "-- Rollback of \"view v\": \"give the view back the security it had\".\n" +
				"-- Rollback of \"materialized view mv\": \"keep the security clause the change gave the materialized view\".\n" +
				"-- Recovery limit: \"Materialized view mv had no SQL SECURITY clause, and ClickHouse has no statement that takes one away. " +
				"The view keeps the clause and its rows; to remove the clause, drop the view and create it again.\"\n" +
				"ALTER TABLE `v` MODIFY SQL SECURITY INVOKER;\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			up, down := plannedViews(c, declaredViews(body, body, desiredSecurity(test.plain), desiredSecurity(test.stored)), test.current)

			c.Assert(up, qt.Equals, test.wantUp)
			c.Assert(down, qt.Equals, test.wantDown)
		})
	}
}

// A source that states no clause changes the query of a view and nothing else,
// so the views written again state the clause the database holds. The probes
// ahead of the first DROP ask for the rights the CREATE needs: refused after the
// DROP, the CREATE leaves no view.
func TestPlanBidirectionalSchemaDiff_KeepsTheSecurityOfReplacedViews(t *testing.T) {
	c := qt.New(t)
	const changed = "SELECT 2 AS c"

	up, down := plannedViews(c, declaredViews(changed, changed, schemaext.Facets{}, schemaext.Facets{}), heldViews(observedSecurity(openView), observedSecurity(bobsView)))

	check := probes("SQL SECURITY NONE", "DEFINER = `bob` SQL SECURITY DEFINER") + "DROP VIEW IF EXISTS `mv`;\n"
	c.Assert(up, qt.Equals, check+"CREATE OR REPLACE VIEW `v` SQL SECURITY NONE AS\nSELECT 2 AS c\n;\n"+
		"CREATE MATERIALIZED VIEW `mv` ENGINE = MergeTree ORDER BY tuple() DEFINER = `bob` SQL SECURITY DEFINER AS\nSELECT 2 AS c\n;\n")
	c.Assert(down, qt.Equals, check+"CREATE OR REPLACE VIEW `v` SQL SECURITY NONE AS\nSELECT 1 AS c\n;\n"+
		"CREATE MATERIALIZED VIEW `mv` ENGINE = MergeTree ORDER BY tuple() DEFINER = `bob` SQL SECURITY DEFINER AS\nSELECT 1 AS c\n;\n")
}

// A changed query replaces the materialized view in both directions, and the
// rollback creates it without the clause it did not have. The file then does not
// say that the clause stays. The declarations of the caller do not change, though
// the plan takes a clause from the database for the plain view.
func TestPlanBidirectionalSchemaDiff_TakesTheClauseOffAReplacedView(t *testing.T) {
	c := qt.New(t)
	current := heldViews(observedSecurity(bobsView), schemaext.Facets{})
	desired := declaredViews("SELECT 2 AS c", "SELECT 2 AS c", schemaext.Facets{}, desiredSecurity(openView))

	up, down := plannedViews(c, desired, current)

	c.Assert(up, qt.Contains, "CREATE OR REPLACE VIEW `v` DEFINER = `bob` SQL SECURITY DEFINER AS\nSELECT 2 AS c")
	c.Assert(up, qt.Contains, "CREATE MATERIALIZED VIEW `mv` ENGINE = MergeTree ORDER BY tuple() SQL SECURITY NONE AS\nSELECT 2 AS c")
	c.Assert(down, qt.Contains, "CREATE MATERIALIZED VIEW `mv` ENGINE = MergeTree ORDER BY tuple() AS\nSELECT 1 AS c")
	c.Assert(down, qt.Contains, "Replacing a materialized view restores its definition and settings but not the rows it held.")
	c.Assert(down, qt.Not(qt.Contains), "had no SQL SECURITY clause")
	c.Assert(desired.Views[0].Facets.IsZero(), qt.IsTrue)
}

// Every clause the server can refuse stands ahead of the first DROP: one probe
// for each clause of a view the plan creates, and the ALTER of a view it keeps.
// After the DROP, a refusal of any of them leaves the dropped view missing. A
// clause that names no account cannot be refused.
func TestPlanBidirectionalSchemaDiff_ChecksEveryClauseBeforeTheFirstDrop(t *testing.T) {
	c := qt.New(t)
	carl := chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "carl"}
	dora := chschema.ViewSecurity{Mode: chschema.SecurityDefiner, Definer: "dora"}
	const held, changed = "SELECT 1 AS c", "SELECT 2 AS c"
	current := &catalog.Database{
		Views: []catalog.View{{Name: "p", Body: held}},
		MatViews: []catalog.MaterializedView{
			{Name: "a", Body: held, Facets: observedSecurity(bobsView)},
			{Name: "b", Body: held, Facets: observedSecurity(chschema.ViewSecurity{Mode: chschema.SecurityDefiner})},
			{Name: "d", Body: held, Facets: observedSecurity(bobsView)},
			{Name: "kept", Body: held, Facets: observedSecurity(bobsView)},
		},
		FeatureCoverage: must.Must(chschema.ViewSecurityCoverage(schemaext.Observed, schemaext.Knowledge{State: schemaext.Complete}, nil)),
	}
	desired := &schemamodel.Database{
		Views: []schemamodel.View{{Name: "created", Body: held, Facets: desiredSecurity(dora)}, {Name: "p", Body: changed, Facets: desiredSecurity(carl)}},
		MaterializedViews: []schemamodel.MaterializedView{
			{Name: "a", Body: changed}, {Name: "b", Body: changed}, {Name: "d", Body: changed, Facets: desiredSecurity(openView)},
			{Name: "kept", Body: held, Facets: desiredSecurity(dora)},
		},
	}

	up, _ := plannedViews(c, desired, current)

	want := "ALTER TABLE `kept` MODIFY DEFINER = `dora` SQL SECURITY DEFINER;\n" +
		probes("DEFINER = `dora` SQL SECURITY DEFINER", "DEFINER = `carl` SQL SECURITY DEFINER", "DEFINER = `bob` SQL SECURITY DEFINER", "SQL SECURITY NONE") +
		"DROP VIEW IF EXISTS `a`;\nDROP VIEW IF EXISTS `b`;\nDROP VIEW IF EXISTS `d`;\n"
	c.Assert(up[:min(len(up), len(want))], qt.Equals, want)
	c.Assert(up[len(want):], qt.Not(qt.Contains), "DROP")
}

// A plan that drops no view has nothing to lose, so the server answers for the
// clause in the statement that states it.
func TestPlanBidirectionalSchemaDiff_ProbesNothingWithoutADrop(t *testing.T) {
	c := qt.New(t)

	up, _ := plannedViews(c, declaredViews("SELECT 2 AS c", "SELECT 1 AS c", desiredSecurity(bobsView), schemaext.Facets{}), heldViews(schemaext.Facets{}, schemaext.Facets{}))

	c.Assert(up, qt.Equals, "CREATE OR REPLACE VIEW `v` DEFINER = `bob` SQL SECURITY DEFINER AS\nSELECT 2 AS c\n;\n")
}

// A materialized view that becomes a plain one is dropped ahead of its
// successor, so the probe runs ahead of that drop, and the held clause goes over
// to the view whose source states none.
func TestPlanBidirectionalSchemaDiff_KeepsTheSecurityOfAViewThatChangesItsKind(t *testing.T) {
	c := qt.New(t)
	current := heldViews(schemaext.Facets{}, observedSecurity(bobsView))
	current.Views = nil
	desired := &schemamodel.Database{Views: []schemamodel.View{{Name: "mv", Body: "SELECT 1 AS c"}}}

	up, _ := plannedViews(c, desired, current)

	c.Assert(up, qt.Equals, probes("DEFINER = `bob` SQL SECURITY DEFINER")+"DROP VIEW IF EXISTS `mv`;\n"+
		"CREATE VIEW `mv` DEFINER = `bob` SQL SECURITY DEFINER AS\nSELECT 1 AS c\n;\n")
}

// The rollback of a removal, and of a plain view that became a materialized one,
// creates each view with the clause it had.
func TestPlanBidirectionalSchemaDiff_RestoresTheSecurityOfRemovedViews(t *testing.T) {
	plain := "CREATE VIEW `v` DEFINER = `bob` SQL SECURITY DEFINER AS\nSELECT 1 AS c"
	materialized := "CREATE MATERIALIZED VIEW `mv` ENGINE = MergeTree ORDER BY tuple() SQL SECURITY NONE AS\nSELECT 1 AS c"
	tests := []struct {
		name    string
		desired *schemamodel.Database
	}{
		{name: "removed", desired: &schemamodel.Database{}},
		{name: "changed kind", desired: &schemamodel.Database{
			Views:             []schemamodel.View{{Name: "mv", Body: "SELECT 1 AS c"}},
			MaterializedViews: []schemamodel.MaterializedView{{Name: "v", Body: "SELECT 1 AS c"}},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			_, down := plannedViews(c, test.desired, heldViews(observedSecurity(bobsView), observedSecurity(openView)))

			c.Assert(down, qt.Contains, plain)
			c.Assert(down, qt.Contains, materialized)
		})
	}
}

// A clause that names no account keeps the definer the database holds when the
// view is written again: the account that applies the plan is another one.
func TestPlanBidirectionalSchemaDiff_KeepsTheDefinerAClauseDoesNotName(t *testing.T) {
	c := qt.New(t)
	unnamed := desiredSecurity(chschema.ViewSecurity{Mode: chschema.SecurityDefiner})
	desired := declaredViews("SELECT 2 AS c", "SELECT 2 AS c", unnamed, unnamed)

	up, _ := plannedViews(c, desired, heldViews(observedSecurity(bobsView), observedSecurity(bobsView)))

	c.Assert(up, qt.Contains, "CREATE OR REPLACE VIEW `v` DEFINER = `bob` SQL SECURITY DEFINER AS\nSELECT 2 AS c")
	c.Assert(up, qt.Contains, "CREATE MATERIALIZED VIEW `mv` ENGINE = MergeTree ORDER BY tuple() DEFINER = `bob` SQL SECURITY DEFINER AS\nSELECT 2 AS c")
	c.Assert(desired.Views[0].Facets, qt.DeepEquals, unnamed)
	c.Assert(desired.MaterializedViews[0].Facets, qt.DeepEquals, unnamed)
}

// A replacement that takes a clause from the read of the database refuses one
// the read could not describe, on a plain view too, whose CREATE OR REPLACE
// would drop it.
func TestCompareRefusesToReplaceAViewWithAnUnreadClause(t *testing.T) {
	c := qt.New(t)
	subject := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindView, "", "v")
	current := heldViews(schemaext.Facets{}, schemaext.Facets{}, schemaext.SubjectCoverage{
		Kind: chschema.ViewSecurityKind, Subject: subject, Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "an unknown mode"},
	})
	desired := declaredViews("SELECT 2 AS c", "SELECT 1 AS c", schemaext.Facets{}, schemaext.Facets{})

	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), desired, current, catalog.ServerInfo{Dialect: "clickhouse"}, nil, builtintest.Runtime())

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*view v is replaced, and its "ptah.run/clickhouse/view-security" could not be read \(an unknown mode\).*`)
	c.Assert(diff, qt.IsNil)
}

// The rollback of a removal creates the view again, so a clause the read could
// not describe refuses the plan.
func TestPlanBidirectionalSchemaDiff_RefusesUnknownRemovedViewSecurity(t *testing.T) {
	c := qt.New(t)
	runtime := builtintest.Runtime()
	subject := objectidentity.NewBuilder(identifier.ForDialect("clickhouse")).SchemaScopedParts(objectidentity.KindView, "", "v")
	current := heldViews(schemaext.Facets{}, schemaext.Facets{}, schemaext.SubjectCoverage{
		Kind: chschema.ViewSecurityKind, Subject: subject, Knowledge: schemaext.Knowledge{State: schemaext.Unrepresentable, Reason: "an unknown mode"},
	})
	desired := &schemamodel.Database{MaterializedViews: []schemamodel.MaterializedView{{Name: "mv", Body: "SELECT 1 AS c"}}}
	diff, err := schemadiff.CompareWithDatabaseInfo(t.Context(), desired, current, catalog.ServerInfo{Dialect: "clickhouse"}, nil, runtime)
	c.Assert(err, qt.IsNil)
	c.Assert(diff.ViewsRemoved, qt.HasLen, 1)

	plan, err := generator.PlanBidirectionalSchemaDiff(t.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: "clickhouse",
	})

	c.Assert(err, qt.ErrorIs, ptaherr.ErrUnsupportedFeature)
	c.Assert(err, qt.ErrorMatches, `.*cannot plan the rollback of removing view v: its "ptah.run/clickhouse/view-security" could not be captured \(an unknown mode\).*`)
	c.Assert(plan, qt.IsNil)
}
