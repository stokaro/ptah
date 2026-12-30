package schemacompare

import (
	"context"
	"io"

	"ptah.run/internal/chpolicy"
)

// PlanningContext attaches execution settings read by the dialect planner.
// Compatibility and native commands use the same path for a project policy.
func (p DiffPolicy) PlanningContext(ctx context.Context, diagnostics io.Writer) context.Context {
	return chpolicy.WithOptions(ctx, chpolicy.Options{Cluster: p.MergeTree.Cluster, MaterializeIndex: p.MergeTree.MaterializeIndex.Value, Diagnostics: diagnostics})
}

type projectDiffPolicyKey struct{}

// WithProjectDiffPolicy returns ctx carrying the policy of a project file's
// diff blocks, for [ProjectDiffPolicyFrom].
//
// It reaches [ptah.run/migration/generator.PlanMigration], whose options are
// public API and hold one value for each setting, with no labeled block: the
// planner resolves them once it knows the dialect it plans for. The
// comparison of [ptah.run/migration/shadow.PlanDynamicRollback] reads only the
// settings the schema.mode block leaves undecided from it.
func WithProjectDiffPolicy(ctx context.Context, policy DiffPolicy) context.Context {
	return context.WithValue(policy.PlanningContext(ctx, nil), projectDiffPolicyKey{}, policy)
}

// ProjectDiffPolicyFrom returns the policy [WithProjectDiffPolicy] put in ctx.
func ProjectDiffPolicyFrom(ctx context.Context) (DiffPolicy, bool) {
	policy, found := ctx.Value(projectDiffPolicyKey{}).(DiffPolicy)
	return policy, found
}
