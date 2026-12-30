package generator

import (
	"context"

	"ptah.run/catalog"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/schemamode"
)

// withDialectDiffPolicy returns policy as a plan for dialect follows it: the
// labeled diff blocks of the project file ctx carries set their values in place
// of the unlabeled block's, and can let the plan rebuild a table. Without such
// a context policy is returned as given. See
// [atlasschema.WithProjectDiffPolicy].
func withDialectDiffPolicy(ctx context.Context, policy DiffPolicy, dialect string) DiffPolicy {
	project, found := atlasschema.ProjectDiffPolicyFrom(ctx)
	if !found {
		return policy
	}
	resolved := project.ForDialect(dialect)
	policy.SkipChangeKinds = resolved.SkipChangeKinds
	policy.ConcurrentIndex = resolved.ConcurrentIndexCreate
	policy.ConcurrentIndexCreateDisabled = resolved.ConcurrentIndexCreateDisabled
	policy.ConcurrentIndexDrop = resolved.ConcurrentIndexDrop
	policy.AllowTableRebuild = policy.AllowTableRebuild || resolved.AllowsTableRebuild(dialect)
	return policy
}

// reviewOtherDialectBlocks refuses a plan that a labeled diff block for another
// dialect would change, and reports the other blocks it does not apply; see
// [atlasschema.DiffPolicy.ReviewOtherDialects].
func reviewOtherDialectBlocks(
	ctx context.Context,
	opts GenerateMigrationOptions,
	compared *difftypes.SchemaDiff,
	info catalog.ServerInfo,
) error {
	project, found := atlasschema.ProjectDiffPolicyFrom(ctx)
	if !found {
		return nil
	}
	return project.ReviewOtherDialects(opts.Diagnostics, compared, info.Dialect, info.Capabilities)
}

// refuseUndecidedDrops refuses a plan that drops an object the schema.mode
// block of the project file ctx carries leaves undecided; see
// [schemamode.RefuseDrops].
func refuseUndecidedDrops(
	ctx context.Context,
	planned *difftypes.SchemaDiff,
	desired *schemamodel.Database,
	opts GenerateMigrationOptions,
) error {
	project, found := atlasschema.ProjectDiffPolicyFrom(ctx)
	if !found {
		return nil
	}
	return schemamode.RefuseDrops(opts.Runtime, project.UndecidedSchemaObjects, planned, desired)
}
