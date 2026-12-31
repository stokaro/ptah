package atlasschema

import (
	"ptah.run/config/projectconfig"
	"ptah.run/core/planext"
	"ptah.run/internal/projectpolicy"
	"ptah.run/internal/schemacompare"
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
		MergeTree: projectpolicy.MergeTreeDiffConfig{
			Cluster:          cfg.Diff.MergeTree.Cluster,
			MaterializeIndex: projectpolicy.ConfigBool(cfg.Diff.MergeTree.MaterializeIndex),
		},
		SkipChangeKinds:               cfg.Diff.SkipChangeKinds(),
		ConcurrentIndexCreate:         cfg.Diff.ConcurrentIndexCreate(),
		ConcurrentIndexDrop:           cfg.Diff.ConcurrentIndexDrop(),
		ConcurrentIndexCreateDisabled: cfg.Diff.ConcurrentIndexCreateDisabled(),
		OnlineAlter:                   cfg.Diff.OnlineAlterRequested(),
		NotNullLockSafe:               cfg.Diff.Postgres.NotNullLockSafe.Value,
		MaterializedLockSafe:          cfg.Diff.Postgres.MaterializedLockSafe.Value,
		Clauses:                       cfg.Diff.StatementClauses(),

		TableRebuildDialects:   cfg.Diff.TableRebuildDialects(),
		UndecidedSchemaObjects: UndecidedSchemaObjects(cfg.Schema.Mode),
	}
	if skips := cfg.Diff.Skip.GuardedSkips(); len(skips) != 0 {
		policy.GuardedSkips = make(map[string]projectpolicy.ConfigBool, len(skips))
		for key, value := range skips {
			policy.GuardedSkips[key] = projectpolicy.ConfigBool(value)
		}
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
		schemacompare.SkipSetting(planext.DropTable):  values.Skip.DropTable,
		schemacompare.SkipSetting(planext.DropColumn): values.Skip.DropColumn,
		schemacompare.SkipSetting(planext.DropIndex):  values.Skip.DropIndex,
		schemacompare.SkipSetting(planext.DropEnum):   values.Skip.DropEnum,
		schemacompare.SkipSetting(planext.DropSchema): values.Skip.DropSchema,
		schemacompare.ConcurrentIndexCreateSetting:    values.ConcurrentIndex.Create,
		schemacompare.ConcurrentIndexDropSetting:      values.ConcurrentIndex.Drop,
		schemacompare.NotNullLockSafeSetting:          values.Postgres.NotNullLockSafe,
		schemacompare.MaterializedLockSafeSetting:     values.Postgres.MaterializedLockSafe,
		schemacompare.AddTableIfNotExistsSetting:      values.Guards.AddTableIfNotExists,
		schemacompare.AddColumnIfNotExistsSetting:     values.Guards.AddColumnIfNotExists,
		schemacompare.AddIndexIfNotExistsSetting:      values.Guards.AddIndexIfNotExists,
		schemacompare.DropTableIfExistsSetting:        values.Guards.DropTableIfExists,
		schemacompare.DropTableCascadeSetting:         values.Guards.DropTableCascade,
		schemacompare.MaterializedWithNoDataSetting:   values.Postgres.MaterializedWithNoData,
	} {
		if value.Set {
			settings[setting] = value.Value
		}
	}
	for name, value := range values.Skip.GuardedSkips() {
		settings[schemacompare.SkipSetting(planext.ChangeKind(name))] = value.Value
	}
	return settings
}

// UndecidedSchemaObjects passes the resolved schema policy to planners that
// run without a project loader. The public configuration types keep their
// own identities even where their fields match these planning values.
func UndecidedSchemaObjects(mode projectconfig.SchemaModeConfig) []projectpolicy.SchemaModeSetting {
	var result []projectpolicy.SchemaModeSetting
	for _, setting := range mode.UndecidedSchemaObjects() {
		result = append(result, projectpolicy.SchemaModeSetting(setting))
	}
	return result
}
