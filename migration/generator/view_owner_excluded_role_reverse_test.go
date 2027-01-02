package generator_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/builtintest"
	"ptah.run/migration/generator"
	"ptah.run/migration/schemadiff"
)

// planBothWaysExcluding plans desired against current in both directions,
// with current read through an exclude selector that matches the role app,
// and returns the statements of each direction.
func planBothWaysExcluding(c *qt.C, desired *schemamodel.Database, current *catalog.Database) (up, down []string) {
	c.Helper()
	runtime := builtintest.Runtime()
	read := must.Must(atlasfilter.ScopeDatabase(current, atlasfilter.Scope{
		Selections: runtime.Selections(), Dialect: platform.Postgres, DefaultSchema: "public", Exclude: []string{"app[type=role]"},
	}))
	diff := must.Must(schemadiff.CompareWithDialect(c.Context(), desired, read, platform.Postgres, runtime))
	plan, err := generator.PlanBidirectionalSchemaDiff(c.Context(), generator.BidirectionalSchemaPlanOptions{
		Runtime: runtime, Diff: diff, DesiredSchema: desired, CurrentSchema: read, Dialect: platform.Postgres,
	})
	c.Assert(err, qt.IsNil)
	caps := capability.ForDialect(platform.Postgres)
	forward, err := builtin.RenderSQLWithCapabilities(platform.Postgres, caps, plan.Forward.Nodes...)
	c.Assert(err, qt.IsNil)
	reverse, err := builtin.RenderSQLWithCapabilities(platform.Postgres, caps, plan.Reverse.Nodes...)
	c.Assert(err, qt.IsNil)
	return sqlutil.SplitStatementsWithComments(forward), sqlutil.SplitStatementsWithComments(reverse)
}

// TestPlanBidirectionalSchemaDiff_RebuildsAViewAnExcludedRoleOwnsBothWays
// changes the body of a materialized view the role app owns, read through an
// exclude selector that matches app. The selector leaves the role unmanaged,
// and the view is still its own: each direction drops the view, creates it
// again and gives it back to app (stokaro/ptah#7597).
func TestPlanBidirectionalSchemaDiff_RebuildsAViewAnExcludedRoleOwnsBothWays(t *testing.T) {
	c := qt.New(t)
	tables, fields, table := matViewOrderTable()
	desired := &schemamodel.Database{Tables: tables, Fields: fields,
		MaterializedViews: []schemamodel.MaterializedView{{Name: "m", Body: "SELECT id FROM t"}},
	}
	current := &catalog.Database{Tables: []catalog.Table{table},
		MatViews:      []catalog.MaterializedView{{Name: "m", Schema: "public", Body: "SELECT id, a FROM t"}},
		ObjectOwners:  []catalog.ObjectOwner{{Kind: "materialized view", Schema: "public", Name: "m", Owner: "app"}},
		ConnectedRole: "migrator",
	}

	up, down := planBothWaysExcluding(c, desired, current)

	c.Assert(up, qt.Contains, `ALTER MATERIALIZED VIEW "m" OWNER TO "app"`)
	c.Assert(down, qt.Contains, `ALTER MATERIALIZED VIEW "public"."m" OWNER TO "app"`)
}

// TestPlanBidirectionalSchemaDiff_GivesAViewBackToAnExcludedRole declares
// another owner for a view the role app owns, read through an exclude
// selector that matches app. The forward plan gives the view away in place,
// and the rollback gives it back to app, the owner the read reported.
func TestPlanBidirectionalSchemaDiff_GivesAViewBackToAnExcludedRole(t *testing.T) {
	c := qt.New(t)
	tables, fields, table := matViewOrderTable()
	desired := &schemamodel.Database{Tables: tables, Fields: fields,
		Views: []schemamodel.View{{Name: "v", Body: "SELECT id FROM t", Owner: "reporting"}},
	}
	current := &catalog.Database{Tables: []catalog.Table{table},
		Views:        []catalog.View{{Name: "v", Schema: "public", Body: "SELECT id FROM t"}},
		ObjectOwners: []catalog.ObjectOwner{{Kind: "view", Schema: "public", Name: "v", Owner: "app"}},
	}

	up, down := planBothWaysExcluding(c, desired, current)

	c.Assert(up, qt.DeepEquals, []string{`ALTER VIEW "v" OWNER TO "reporting"`})
	c.Assert(down, qt.DeepEquals, []string{`ALTER VIEW "public"."v" OWNER TO "app"`})
}
