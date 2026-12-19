package postgres_test

import (
	"context"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform/capability"
	"ptah.run/core/platform/identifier"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// Excluding a role removes the role from the description, not the objects it
// owns. A rebuilt view whose owner was excluded is still given back to that
// owner instead of falling to the connected role (stokaro/ptah#7597).
func TestViewRebuild_KeepsAnOwnerExcludedFromRoles_HappyPath(t *testing.T) {
	c := qt.New(t)
	live := rebuildState{skuType: liveSKU, objects: []rebuildObject{orderTotals, orderReport}, connected: "postgres",
		roles: []string{"reporting"}, owners: map[string]string{"order_totals": "reporting", "order_report": "reporting"}}
	declared := rebuildState{skuType: declaredSKU, objects: []rebuildObject{orderTotalsChanged, orderReport}}

	database, err := atlasfilter.ExcludeDatabase(builtintest.Runtime().Selections(), liveRebuild(live), []string{"reporting[type=role]"})
	c.Assert(err, qt.IsNil)
	c.Assert(database.Roles, qt.HasLen, 0)
	c.Assert(database.ObjectOwners, qt.HasLen, 2)

	semantics := identifier.ForDialect("postgres")
	semantics.SearchPath = []string{"public"}
	diff := must.Must(schemadiff.CompareWithDatabaseInfo(c.Context(), declaredRebuild(declared), database,
		catalog.ServerInfo{Dialect: "postgres", Schema: "public", IdentifierSemantics: semantics}, nil, must.Must(builtin.New())))
	got, err := planner.GenerateSchemaDiffSQLStatementsWithOptions(context.Background(), must.Must(builtin.New()), diff, "postgres",
		planext.Options{Capabilities: capability.ForDialect("postgres"), Statements: planext.StatementStyleExact})

	c.Assert(err, qt.IsNil)
	c.Assert(got, qt.DeepEquals, []string{
		`DROP VIEW "order_report"`, `DROP MATERIALIZED VIEW "order_totals"`,
		createTotalsChanged, ownTotalsToReporting, createReport, ownReportToReporting,
	})
}
