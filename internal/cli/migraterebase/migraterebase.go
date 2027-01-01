// Package migraterebase implements the migrations rebase command: it moves a
// migration to the end of history by re-timestamping its up/down pair and
// rewriting the integrity file, refusing to rebase an already-applied migration
// unless forced (#662).
package migraterebase

import (
	"fmt"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/migratemaint"
	"ptah.run/internal/migrateops"
	"ptah.run/migration/migrationfile"
)

// NewMigrateRebaseCommand returns the migrations rebase command.
func NewMigrateRebaseCommand() *cobra.Command {
	opts := &migratemaint.Options{}
	cmd := &cobra.Command{
		Use:   "rebase",
		Short: "Move a migration to the end of history and rewrite the integrity file",
		Long: `migrations rebase re-timestamps a migration's up/down pair to a fresh version
greater than every existing version, so it applies after concurrently-merged
work, then rewrites ptah.sum / atlas.sum. Because it changes the migration's
version, it is only valid for an unapplied migration: it refuses a migration that
is already applied in the database given by --db-url unless --force is passed;
without --db-url it warns that applied state was not verified.

Repeat --version to move several migrations in one run. They go to the end in the
order the flags are given, and the integrity file is rewritten once. When one of
them cannot be moved, no file is renamed.`,
		Args:          cmdutil.NoPositionalArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runRebase(cmd, opts)
		},
	}
	migratemaint.RegisterRepeatableFlags(cmd.Flags(), opts)
	cmd.SetFlagErrorFunc(cmdutil.FlagErrorFunc)
	return cmd
}

func runRebase(cmd *cobra.Command, opts *migratemaint.Options) error {
	r, err := opts.Resolve(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	dir, format := r.Dir, r.Format
	if err := opts.Guard(cmd.Context(), cmd.OutOrStdout(), r.Versions, format, migratemaint.RemoveOrRename); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	moved, res, err := migrateops.Rebase(dir, r.Versions, format, migrationfile.AtlasTemplateData{Env: opts.AtlasEnv})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	out := cmd.OutOrStdout()
	for _, migration := range moved {
		if migration.Checkpoint != "" {
			fmt.Fprintf(cmd.ErrOrStderr(), "warning: migration %s moved past checkpoint %s. Verify that the checkpoint does not already contain this change.\n", migration.Version, migration.Checkpoint)
		}
		fmt.Fprintf(out, "Rebased migration %s to %d\n", migration.Version, migration.NewVersion)
		for _, f := range migration.Files {
			fmt.Fprintf(out, "  %s/%s\n", dir, f)
		}
	}
	fmt.Fprintf(out, "Wrote %s/%s\n", dir, res.SumFile)
	return nil
}
