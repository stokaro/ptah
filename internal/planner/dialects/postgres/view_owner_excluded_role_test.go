package postgres_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// An exclude selector that matches a role keeps Ptah from creating, altering
// or dropping the role. It does not move what the role owns: these tests plan
// from a read the selector narrowed, as `schema apply --exclude` narrows it,
// and the plans are the ones a read without the selector gets
// (stokaro/ptah#7597).

// planExcluding plans declared against live, read through exclude.
func planExcluding(c *qt.C, live, declared rebuildState, exclude []string) ([]string, error) {
	c.Helper()
	runtime := builtintest.Runtime()
	read := must.Must(atlasfilter.ScopeDatabase(liveRebuild(live), atlasfilter.Scope{
		Selections: runtime.Selections(), Dialect: "postgres", DefaultSchema: "public", Exclude: exclude,
	}))
	semantics := identifier.ForDialect("postgres")
	semantics.SearchPath = []string{"public"}
	diff := must.Must(schemadiff.CompareWithDatabaseInfo(c.Context(), declaredRebuild(declared), read,
		catalog.ServerInfo{Dialect: "postgres", Schema: "public", IdentifierSemantics: semantics}, nil, runtime))
	return planner.GenerateSchemaDiffSQLStatementsWithOptions(c.Context(), runtime, diff, "postgres",
		planext.Options{Capabilities: capability.ForDialect("postgres"), Statements: planext.StatementStyleExact})
}

// ownerSelectors are the exclusions each test plans under: none, the role
// that owns the views, and every role.
var ownerSelectors = []struct {
	name    string
	exclude []string
}{
	{name: "no selector"},
	{name: "the owning role by name", exclude: []string{"reporting[type=role]"}},
	{name: "every role", exclude: []string{"*[type=role]"}},
}

// TestViewRebuild_KeepsAnOwnerAnExcludeSelectorMatches_HappyPath rebuilds a
// view and a materialized view whose declarations name no owner and which the
// role reporting holds. Under each selector the plan gives both back to
// reporting after it creates them again; without that, the role applying the
// plan would own them.
func TestViewRebuild_KeepsAnOwnerAnExcludeSelectorMatches_HappyPath(t *testing.T) {
	live := rebuildState{skuType: liveSKU, objects: []rebuildObject{orderTotals, orderReport}, connected: "postgres",
		owners: map[string]string{"order_totals": "reporting", "order_report": "reporting"}}
	declared := rebuildState{skuType: declaredSKU, objects: []rebuildObject{orderTotalsChanged, orderReport}}
	for _, selector := range ownerSelectors {
		t.Run(selector.name, func(t *testing.T) {
			c := qt.New(t)

			got, err := planExcluding(c, live, declared, selector.exclude)

			c.Assert(err, qt.IsNil)
			c.Assert(got, qt.DeepEquals, []string{
				`DROP VIEW "order_report"`, `DROP MATERIALIZED VIEW "order_totals"`,
				createTotalsChanged, ownTotalsToReporting, createReport, ownReportToReporting,
			})
		})
	}
}

// TestViewOwner_AnOwnerAnExcludeSelectorMatches_HappyPath declares an owner
// for views the role reporting holds and the plan keeps. Under each selector
// the declared owner reporting already has them, so the plan is empty; another
// declared owner is given in place.
func TestViewOwner_AnOwnerAnExcludeSelectorMatches_HappyPath(t *testing.T) {
	reporting := map[string]string{"order_totals": "reporting", "order_report": "reporting"}
	auditors := map[string]string{"order_totals": "Audit Team", "order_report": "Audit Team"}
	tests := []struct {
		name     string
		declared map[string]string
		want     []string
	}{
		{name: "the owner the views have", declared: reporting, want: make([]string, 0)},
		{name: "another owner", declared: auditors, want: []string{ownReportToAuditors, ownTotalsToAuditors}},
	}
	for _, selector := range ownerSelectors {
		for _, test := range tests {
			t.Run(selector.name+"/"+test.name, func(t *testing.T) {
				c := qt.New(t)
				live := rebuildState{skuType: declaredSKU, objects: []rebuildObject{orderTotals, orderReport}, owners: reporting}
				declared := rebuildState{skuType: declaredSKU, objects: []rebuildObject{orderTotals, orderReport}, owners: test.declared}

				got, err := planExcluding(c, live, declared, selector.exclude)

				c.Assert(err, qt.IsNil)
				c.Assert(got, qt.DeepEquals, test.want)
			})
		}
	}
}
