package modelast_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/builtintest"
	"ptah.run/internal/modelast"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

// objectSkippedMarker is the tail of the diagnostic the PostgreSQL-family
// renderer writes in place of an object its capability set refuses. Both
// surfaces reach that renderer, so the marker is how a census tells "the target
// was told it cannot host this" apart from "nobody mentioned it".
const objectSkippedMarker = "is not supported by this target; skipped."

// TestRenderAndPlanAgreeOnEveryPostgresFamilyTarget is stokaro/ptah#929 item 4:
// offline `schema render` and the live `schema apply` plan must give the same
// answer for the same desired schema on the same PostgreSQL-family target.
//
// The reported defect was one-sided. `schema render --dialect yugabytedb`
// emitted a single CREATE TABLE while `schema apply --dry-run` against a live
// YugabyteDB planned six statements, because the offline converter gated every
// PostgreSQL object kind on a predicate matching only the literal strings
// "postgres" and "postgresql" while the planner routed cockroachdb and
// yugabytedb through the PostgreSQL planner with no such gate. The two
// commands disagreed about the same file, and the omitting side said nothing.
//
// The comparison is a census rather than a text diff on purpose. The two
// surfaces legitimately order their statements differently, and the planner
// writes an idempotent `DROP POLICY IF EXISTS` ahead of a policy the offline
// renderer creates outright. Neither is an object appearing on one surface and
// vanishing on the other, which is the only difference this test is about. So
// each surface is reduced to, per AST node kind, how many nodes it produced and
// how many of those the renderer answered with a named skip. That reduction
// catches an object dropped by either side, and it also catches the residue
// shape #1447 recorded: one surface naming a skip while the other stays silent.
//
// Two other tests already stand on this ground, and this one is placed where it
// is because of what neither can reach:
//
//   - migration/planner.TestObjectKinds_NeitherPathLosesAnObject classifies each
//     (dialect, object) cell as ddl / skipped / silent. Its rows are
//     objectKindGates, which is one row per capability KEY, so it is complete
//     over the things a preset can refuse: views, matviews, functions, triggers,
//     sequences, roles, grants, RLS and policies. Extensions, domains, composite
//     types and range types have no capability key, so they have no row there.
//     Those are exactly the kinds #929's own item-5 measurement called the widest
//     hole. This test needs no key, because it asks the two surfaces about each
//     other rather than about a preset.
//   - TestCollectDatabase_EveryDialectGetsEveryDeclaredObject in this package pins
//     the render surface against the fixture, on every dialect. It says nothing
//     about the plan surface, which is the other half of a disagreement.
//
// The fixture is shared with that second test on purpose:
// TestCollectDatabase_TheRoutingFixtureCoversEveryDeclaredCollection holds it
// complete over schemamodel.Database by reflection, so an object kind added to the
// schema model cannot quietly fall outside this comparison.
//
// The live half of this measurement is
// TestSchemaRenderAndPlanCatalogAgreementE2E in ./integration, which applies
// both surfaces and reads the catalog back. This half needs no server.
func TestRenderAndPlanAgreeOnEveryPostgresFamilyTarget(t *testing.T) {
	c := qt.New(t)

	dialects := postgresFamilyPlannerDialects(c)

	// Control on the enumeration: a filter that matched nothing, or a registry
	// that had not initialized, would make every loop below vacuous.
	c.Assert(len(dialects) > 1, qt.IsTrue,
		qt.Commentf("planner registry reported %d PostgreSQL-family dialects: %v",
			len(dialects), dialects))

	for _, dialect := range dialects {
		t.Run(dialect, func(t *testing.T) {
			assertRenderAndPlanAgree(qt.New(t), dialect)
		})
	}
}

// ownedSharedKinds are the routed kinds of the shared declarations the
// PostgreSQL family leaves to their owner: row-level security.
var ownedSharedKinds = []string{"AlterTableEnableRLSNode", "CreatePolicyNode"}

// assertRenderAndPlanAgree is the per-dialect body.
func assertRenderAndPlanAgree(c *qt.C, dialect string) {
	c.Helper()
	desired := routingFixture()
	// The PostgreSQL family holds row-level security in its owner's models,
	// and both surfaces refuse the shared declarations the fixture carries
	// for the other targets.
	desired.RLSPolicies, desired.RLSEnabledTables = nil, nil

	renderCensus := surfaceCensus(c, dialect, must.Must(modelast.CollectDatabase(desired, dialect, modelast.Lowering{Context: context.Background()})).Statements)

	planNodes, err := planner.GenerateSchemaDiffAST(
		context.Background(), builtintest.Runtime(),
		must.Must(schemadiff.CompareWithDialect(c.Context(), &desired, &catalog.Database{}, dialect, builtintest.Runtime())),

		dialect,
	)

	c.Assert(err, qt.IsNil)
	planCensus := surfaceCensus(c, dialect, planNodes)

	// Non-vacuity: two empty censuses are equal. The fixture declares one
	// object of every kind in routedKinds, and each of those kinds is one
	// AST node kind, so a surface that carried them all reports exactly
	// that many rows, plus the kinds below that the fixture causes without
	// declaring.
	//
	// Check rather than Assert so a surface that lost a kind still reaches
	// the comparison below, which is the assertion that names which kind
	// went missing on which side.
	c.Check(renderCensus, qt.HasLen, len(routedKinds)-len(ownedSharedKinds),
		qt.Commentf("render surface census:\n%s", strings.Join(renderCensus, "\n")))

	c.Assert(planCensus, qt.DeepEquals, renderCensus,
		qt.Commentf("render and plan disagree for %s\nrender:\n%s\nplan:\n%s",
			dialect, strings.Join(renderCensus, "\n"), strings.Join(planCensus, "\n")))
}

// postgresFamilyPlannerDialects lists the registered planner dialects that
// platform calls PostgreSQL-family.
//
// It is derived from the registry and the predicate rather than written out,
// because item 4 is about the family and not about three names somebody
// remembered. A fifth member registered tomorrow is measured the same day.
func postgresFamilyPlannerDialects(c *qt.C) []string {
	registered := builtintest.Runtime().Targets()
	return slices.DeleteFunc(registered, func(dialect string) bool {
		return !platform.IsPostgresFamily(dialect)
	})
}

// surfaceCensus reduces one surface's AST nodes to one sorted line per node
// kind: how many were produced, and how many of those the renderer refused with
// a named skip.
//
// Each node is rendered on its own so the count is per object rather than per
// document; rendering the whole slice at once would let one node's text hide
// another's absence.
func surfaceCensus(c *qt.C, dialect string, nodes []ast.Node) []string {
	c.Helper()

	produced := make(map[string]int)
	skipped := make(map[string]int)
	for _, node := range nodes {
		sql, err := builtin.RenderSQL(dialect, node)
		c.Assert(err, qt.IsNil, qt.Commentf("rendering %T for %s", node, dialect))

		kind := strings.TrimPrefix(fmt.Sprintf("%T", node), "*ast.")
		produced[kind]++
		skipped[kind] += strings.Count(sql, objectSkippedMarker)
	}

	lines := make([]string, 0, len(produced))
	for kind, count := range produced {
		lines = append(lines, fmt.Sprintf("%-32s produced=%d skipped=%d", kind, count, skipped[kind]))
	}
	slices.Sort(lines)
	return lines
}

func TestRenderAndPlanCreateAnImplicitSchema(t *testing.T) {
	for _, dialect := range []string{"postgres", "cockroachdb", "yugabytedb", "sqlserver"} {
		t.Run(dialect, func(t *testing.T) {
			c := qt.New(t)
			desired := schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "A", Schema: "app", Name: "items"}, {StructName: "B", Schema: "app", Name: "groups"}},
				Fields: []schemamodel.Field{{StructName: "A", Name: "id", Type: "INTEGER", Primary: true}, {StructName: "B", Name: "id", Type: "INTEGER", Primary: true}},
			}
			rt := builtintest.Runtime()
			rendered := must.Must(modelast.CollectDatabase(desired, dialect, modelast.Lowering{Context: t.Context()})).Statements
			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), &desired, &catalog.Database{}, dialect, rt))
			planned := must.Must(planner.GenerateSchemaDiffAST(t.Context(), rt, diff, dialect))
			for _, nodes := range [][]ast.Node{rendered, planned} {
				sql, err := builtin.RenderSQL(dialect, nodes...)
				c.Assert(err, qt.IsNil)
				c.Assert(strings.Count(sql, "CREATE SCHEMA"), qt.Equals, 1, qt.Commentf("%s", sql))
				c.Assert(strings.Index(sql, "CREATE SCHEMA") < strings.Index(sql, "CREATE TABLE"), qt.IsTrue)
			}
		})
	}
}

func TestSQLServerImplicitSchemas(t *testing.T) {
	for _, test := range []struct {
		name    string
		creates int
	}{
		{"pg_archive", 1}, {"dbo", 0}, {"sys", 0}, {"INFORMATION_SCHEMA", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			const dialect = "sqlserver"
			desired := schemamodel.Database{
				Tables: []schemamodel.Table{{StructName: "A", Schema: test.name, Name: "items"}},
				Fields: []schemamodel.Field{{StructName: "A", Name: "id", Type: "INTEGER", Primary: true}},
			}
			rt := builtintest.Runtime()
			rendered := must.Must(modelast.CollectDatabase(desired, dialect, modelast.Lowering{Context: t.Context()})).Statements
			diff := must.Must(schemadiff.CompareWithDialect(t.Context(), &desired, &catalog.Database{}, dialect, rt))
			planned := must.Must(planner.GenerateSchemaDiffAST(t.Context(), rt, diff, dialect))
			for _, nodes := range [][]ast.Node{rendered, planned} {
				sql, err := builtin.RenderSQL(dialect, nodes...)
				c.Assert(err, qt.IsNil)
				c.Assert(strings.Count(sql, "CREATE SCHEMA"), qt.Equals, test.creates, qt.Commentf("%s", sql))
			}
		})
	}
}
