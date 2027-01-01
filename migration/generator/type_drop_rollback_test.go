package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/planext"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/feature/pgtype"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// TestPlanBidirectionalSchemaDiff_TypeDropRollback plans the removal of a
// domain in both statement styles. An annotated plan drops it with CASCADE,
// which takes the columns of that type too, and only its rollback has columns
// to report. An exact plan drops the domain alone.
func TestPlanBidirectionalSchemaDiff_TypeDropRollback(t *testing.T) {
	for _, test := range []struct {
		name    string
		style   planext.StatementStyle
		forward string
		reverse string
	}{
		{
			name: "annotated", style: planext.StatementStyleAnnotated,
			forward: "-- WARNING: Make sure no columns use this domain!\nDROP DOMAIN IF EXISTS \"public\".\"email\" CASCADE;\n",
			reverse: `-- Rollback of "PostgreSQL domain public.email": "create the domain again as it was".` + "\n" +
				`-- Recovery limit: "The columns and other objects that the drop of domain public.email removed with CASCADE are not created again, ` +
				`and the values of those columns are not restored."` + "\n" +
				"CREATE DOMAIN \"public\".\"email\" AS text;\n",
		},
		{
			name: "exact", style: planext.StatementStyleExact,
			forward: "DROP DOMAIN \"public\".\"email\";\n",
			reverse: "CREATE DOMAIN \"public\".\"email\" AS text;\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := builtintest.Runtime()
			desired := &schemamodel.Database{FeatureCoverage: must.Must(pgtype.CompleteCoverage(schemaext.Desired))}
			current := &catalog.Database{
				FeatureObjects: must.Must(schemaext.NewObjects(must.Must(pgtype.ObservedObject(
					pgtype.Ref(pgtype.DomainKind, "public", "email"), &pgtype.ObservedDomain{BaseType: "text"})))),
				FeatureCoverage: must.Must(pgtype.CompleteCoverage(schemaext.Observed)),
			}
			diff := must.Must(schemadiff.CompareWithDialect(c.Context(), desired, current, platform.Postgres, runtime))

			plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
				Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.Postgres,
				Policy: generator.BidirectionalPlanPolicy{Statements: test.style},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(must.Must(builtin.RenderSQL(platform.Postgres, plan.Forward.Nodes...)), qt.Equals, test.forward)
			c.Assert(must.Must(builtin.RenderSQL(platform.Postgres, plan.Reverse.Nodes...)), qt.Equals, test.reverse)
		})
	}
}

// TestPlanBidirectionalSchemaDiff_EnumDropRollback plans the removal of an enum
// in both statement styles. It is no owner's object, and its rollback states the
// same limit: an annotated plan drops the type with CASCADE, and an exact plan
// drops it alone. The rollback of a created enum drops it and has no limit.
func TestPlanBidirectionalSchemaDiff_EnumDropRollback(t *testing.T) {
	desired := &schemamodel.Database{Enums: []schemamodel.Enum{{Name: "state", Values: []string{"on"}}}}
	current := &catalog.Database{Enums: []catalog.Enum{{Name: "mood", Schema: "app", Values: []string{"ok", "sad"}}}}
	for _, test := range []struct {
		name    string
		style   planext.StatementStyle
		forward string
		reverse string
	}{
		{
			name: "annotated", style: planext.StatementStyleAnnotated,
			forward: "CREATE TYPE \"state\" AS ENUM ('on');\n" +
				"-- WARNING: Make sure no tables use this enum!\nDROP TYPE IF EXISTS \"app\".\"mood\" CASCADE;\n",
			reverse: `-- Recovery limit: "The columns and other objects that the drop of enum app.mood removed with CASCADE are not created again, ` +
				`and the values of those columns are not restored."` + "\n" +
				"CREATE SCHEMA IF NOT EXISTS \"app\";\nCREATE TYPE \"app\".\"mood\" AS ENUM ('ok', 'sad');\n" +
				"-- WARNING: Make sure no tables use this enum!\nDROP TYPE IF EXISTS \"state\" CASCADE;\n",
		},
		{
			name: "exact", style: planext.StatementStyleExact,
			forward: "CREATE TYPE \"state\" AS ENUM ('on');\nDROP TYPE \"app\".\"mood\";\n",
			reverse: "CREATE SCHEMA IF NOT EXISTS \"app\";\nCREATE TYPE \"app\".\"mood\" AS ENUM ('ok', 'sad');\nDROP TYPE \"state\";\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			runtime := must.Must(builtin.New())
			diff := must.Must(schemadiff.CompareWithDialect(c.Context(), desired, current, platform.Postgres, runtime))

			plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
				Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: current, Dialect: platform.Postgres,
				Policy: generator.BidirectionalPlanPolicy{Statements: test.style},
			})

			c.Assert(err, qt.IsNil)
			c.Assert(must.Must(builtin.RenderSQL(platform.Postgres, plan.Forward.Nodes...)), qt.Equals, test.forward)
			c.Assert(must.Must(builtin.RenderSQL(platform.Postgres, plan.Reverse.Nodes...)), qt.Equals, test.reverse)
		})
	}
}
