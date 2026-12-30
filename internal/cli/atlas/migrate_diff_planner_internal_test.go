package atlas

// White-box testing required: the dependency-injection choice is intentionally
// private to the compatibility adapter. The shared planner and the internal
// migrate-diff consumer have black-box coverage in their owning packages.

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/go-extras/go-kit/must"

	"ptah.run/catalog"
	"ptah.run/core/ast"
	"ptah.run/core/difftypes"
	"ptah.run/core/platform"
	"ptah.run/core/platform/capability"
	"ptah.run/core/schemamodel"
	"ptah.run/engine/builtin"
	"ptah.run/internal/atlasmigrate"
	"ptah.run/internal/atlasmigrateimport"
)

func TestCompatBidirectionalPlannerForFormat_NativeAtlasStaysForwardOnly(t *testing.T) {
	c := qt.New(t)

	planner := compatBidirectionalPlannerForFormat(atlasmigrateimport.FormatAtlas, must.Must(builtin.New()))

	c.Assert(planner, qt.IsNil)
}

func TestCompatBidirectionalPlannerForFormat_ForeignLayoutKeepsYugabyteBlockingRollback(t *testing.T) {
	c := qt.New(t)
	planFn := compatBidirectionalPlannerForFormat(atlasmigrateimport.FormatGolangMigrate, must.Must(builtin.New()))
	c.Assert(planFn, qt.IsNotNil)
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{
		StructName: "User", Name: "idx_users_email", Fields: []string{"email"},
	}, TableName: "users"}})

	plan, err := planFn(t.Context(), atlasmigrate.BidirectionalPlanInput{
		Diff: diff,
		DesiredSchema: &schemamodel.Database{
			Tables: []schemamodel.Table{{StructName: "User", Name: "users"}},
			Indexes: []schemamodel.Index{{
				StructName: "User", Name: "idx_users_email", Fields: []string{"email"},
			}},
		},
		CurrentSchema:         &catalog.Database{},
		Dialect:               platform.YugabyteDB,
		Capabilities:          capability.YugabyteDB25(),
		ConcurrentIndexCreate: true,
	})

	c.Assert(err, qt.IsNil)
	c.Assert(plan.ForwardNodes, qt.HasLen, 1)
	forward, ok := plan.ForwardNodes[0].(*ast.IndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(forward.Concurrently, qt.IsTrue)
	c.Assert(plan.ReverseNodes, qt.HasLen, 1)
	reverse, ok := plan.ReverseNodes[0].(*ast.DropIndexNode)
	c.Assert(ok, qt.IsTrue)
	c.Assert(reverse.Concurrently, qt.IsFalse)
	c.Assert(plan.ReverseRequiresNoTransaction, qt.IsFalse)
}

func TestCompatBidirectionalPlannerForFormat_ExplicitUnavailableForwardStillRefuses(t *testing.T) {
	c := qt.New(t)
	planFn := compatBidirectionalPlannerForFormat(atlasmigrateimport.FormatGolangMigrate, must.Must(builtin.New()))
	c.Assert(planFn, qt.IsNotNil)
	diff := &difftypes.SchemaDiff{}
	diff.SetIndexAdditions(difftypes.IndexChanges{{Index: schemamodel.Index{
		StructName: "User", Name: "idx_users_email", Fields: []string{"email"},
	}, TableName: "users"}})

	plan, err := planFn(t.Context(), atlasmigrate.BidirectionalPlanInput{
		Diff:                  diff,
		DesiredSchema:         &schemamodel.Database{},
		CurrentSchema:         &catalog.Database{},
		Dialect:               platform.CockroachDB,
		Capabilities:          capability.CockroachDB23(),
		ConcurrentIndexCreate: true,
	})

	c.Assert(plan, qt.DeepEquals, atlasmigrate.BidirectionalPlan{})
	c.Assert(err, qt.ErrorMatches,
		`CREATE INDEX CONCURRENTLY requested by diff\.concurrent_index\.create cannot be generated for dialect "cockroachdb": target capability create_index_concurrently is unavailable\. In ptah\.yaml, unset diff\.concurrent_index`)
}
