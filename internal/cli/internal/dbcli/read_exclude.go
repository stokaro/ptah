package dbcli

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/readscope"
)

// ExcludeFlagName is the flag that leaves schema objects out of a run.
const ExcludeFlagName = "exclude"

// ProjectFile names the file whose exclude list a command without --exclude reads,
// for [readscope.LeaveOutWithSetting].
const ProjectFile = "the project file, ptah.yaml or atlas.hcl"

// WithExcludeAdvice returns ctx, the context of a run of cmd, saying that an
// object is left out of the run with --exclude, where cmd has that flag. A
// reader that refuses an object repeats the advice ([readscope.LeaveOutWith]),
// and a command without the flag gives none. The programs ask it before every
// command, so that a refusal never names a flag the command does not take.
func WithExcludeAdvice(cmd *cobra.Command, ctx context.Context) context.Context {
	if cmd.Flags().Lookup(ExcludeFlagName) == nil {
		return ctx
	}
	return readscope.LeaveOutWithFlag(ctx)
}

// RegisterReadExcludeFlag adds --exclude to a command that describes a
// database.
func RegisterReadExcludeFlag(cmd *cobra.Command, target *[]string) {
	cmd.Flags().StringArrayVar(target, ExcludeFlagName, nil, "Schema objects to exclude from the output (Atlas-style selectors)")
}

// ReadSchemaExcluding reads the schemas of the database conn reaches without the
// objects exclude names, for a command that describes a database. A selector
// counts its parts from the connection's schema, as in the other native
// commands ([atlasfilter.NativeNaming]), and one that matches nothing is a
// warning on cmd's error stream.
func ReadSchemaExcluding(
	cmd *cobra.Command, conn *dbschema.DatabaseConnection, schemas, exclude []string,
) (*catalog.Database, error) {
	ctx := cmd.Context()
	runtime, err := engineruntime.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	exclusion, err := atlasfilter.NewExclusion(runtime, exclude)
	if err != nil {
		return nil, fmt.Errorf("invalid --%s: %w", ExcludeFlagName, err)
	}
	database, err := dbschema.ReadSchemaWithSchemasContext(exclusion.ReadContext(ctx), conn, schemas)
	if err != nil {
		return nil, err
	}
	kept, report, err := exclusion.Observed(database, atlasfilter.NativeNaming(conn.Info()))
	if err != nil {
		return nil, fmt.Errorf("apply --%s: %w", ExcludeFlagName, err)
	}
	sources := atlasfilter.ExcludeSources{}
	sources.Add(flagSource(cmd, ExcludeFlagName), exclude...)
	atlasfilter.ReportUnmatched(cmd.ErrOrStderr(), sources, report)
	return kept, nil
}
