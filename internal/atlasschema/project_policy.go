package atlasschema

import (
	"context"
	"io"

	"ptah.run/config/projectconfig"
	"ptah.run/core/planext"
	"ptah.run/internal/chpolicy"
)

// ProjectDiffPolicy is the diff policy of a project file's diff blocks, for
// both command trees: the unlabeled block's values, the dialects a labeled
// block lets a table be rebuilt on, and for each dialect a labeled block names,
// the values the labeled blocks set, which a plan reads once it knows its
// dialect ([DiffPolicy.ForDialect]). It holds the settings an env's
// schema.mode block leaves undecided too, since a plan reads both after the
// comparison.
func ProjectDiffPolicy(cfg projectconfig.Config) DiffPolicy {
	policy := DiffPolicy{
		MergeTree:                     cfg.Diff.MergeTree,
		SkipChangeKinds:               cfg.Diff.SkipChangeKinds(),
		GuardedSkips:                  cfg.Diff.Skip.GuardedSkips(),
		ConcurrentIndexCreate:         cfg.Diff.ConcurrentIndexCreate(),
		ConcurrentIndexDrop:           cfg.Diff.ConcurrentIndexDrop(),
		ConcurrentIndexCreateDisabled: cfg.Diff.ConcurrentIndexCreateDisabled(),
		OnlineAlter:                   cfg.Diff.OnlineAlterRequested(),
		NotNullLockSafe:               cfg.Diff.Postgres.NotNullLockSafe.Value,
		MaterializedLockSafe:          cfg.Diff.Postgres.MaterializedLockSafe.Value,
		Clauses:                       cfg.Diff.StatementClauses(),

		TableRebuildDialects:   cfg.Diff.TableRebuildDialects(),
		UndecidedSchemaObjects: cfg.Schema.Mode.UndecidedSchemaObjects(),
	}
	for _, dialect := range cfg.Diff.PolicyDialects() {
		labeled := cfg.Diff.Dialects[dialect]
		if policy.Dialects == nil {
			policy.Dialects = make(map[string]DialectDiffPolicy)
		}
		policy.Dialects[dialect] = DialectDiffPolicy{
			TopLevel: diffSettings(labeled.TopLevel),
			Env:      diffSettings(labeled.Env),
		}
	}
	return policy
}

// diffSettings returns the values one labeled diff block sets, by the name the
// project file gives each.
func diffSettings(values projectconfig.DialectDiffValues) DiffSettings {
	settings := make(DiffSettings)
	for setting, value := range map[DiffSetting]projectconfig.ConfigBool{
		SkipSetting(planext.DropTable):  values.Skip.DropTable,
		SkipSetting(planext.DropColumn): values.Skip.DropColumn,
		SkipSetting(planext.DropIndex):  values.Skip.DropIndex,
		SkipSetting(planext.DropEnum):   values.Skip.DropEnum,
		SkipSetting(planext.DropSchema): values.Skip.DropSchema,
		ConcurrentIndexCreateSetting:    values.ConcurrentIndex.Create,
		ConcurrentIndexDropSetting:      values.ConcurrentIndex.Drop,
		notNullLockSafeSetting:          values.Postgres.NotNullLockSafe,
		materializedLockSafeSetting:     values.Postgres.MaterializedLockSafe,
		addTableIfNotExistsSetting:      values.Guards.AddTableIfNotExists,
		addColumnIfNotExistsSetting:     values.Guards.AddColumnIfNotExists,
		addIndexIfNotExistsSetting:      values.Guards.AddIndexIfNotExists,
		dropTableIfExistsSetting:        values.Guards.DropTableIfExists,
		dropTableCascadeSetting:         values.Guards.DropTableCascade,
		materializedWithNoDataSetting:   values.Postgres.MaterializedWithNoData,
	} {
		if value.Set {
			settings[setting] = value.Value
		}
	}
	for name, value := range values.Skip.GuardedSkips() {
		settings[SkipSetting(planext.ChangeKind(name))] = value.Value
	}
	return settings
}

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
