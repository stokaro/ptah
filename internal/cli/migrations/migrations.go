// Package migrations contains Ptah's native migration command group.
package migrations

import (
	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/providercommand"
	"ptah.run/internal/cli/lint"
	"ptah.run/internal/cli/migrate"
	"ptah.run/internal/cli/migratebaseline"
	"ptah.run/internal/cli/migratecheckpoint"
	"ptah.run/internal/cli/migratedata"
	"ptah.run/internal/cli/migratedown"
	"ptah.run/internal/cli/migrateedit"
	"ptah.run/internal/cli/migratehash"
	"ptah.run/internal/cli/migratelog"
	"ptah.run/internal/cli/migratels"
	"ptah.run/internal/cli/migraterebase"
	"ptah.run/internal/cli/migraterepair"
	"ptah.run/internal/cli/migraterm"
	"ptah.run/internal/cli/migraterollout"
	"ptah.run/internal/cli/migrateset"
	"ptah.run/internal/cli/migrateshow"
	"ptah.run/internal/cli/migratestatus"
	"ptah.run/internal/cli/migratetag"
	"ptah.run/internal/cli/migrateup"
	"ptah.run/internal/cli/migratevalidate"
	"ptah.run/internal/cli/migrationsdrift"
	"ptah.run/internal/cli/migrationsimport"
	"ptah.run/internal/cli/migrationspull"
	"ptah.run/internal/cli/migrationspush"
	"ptah.run/internal/cli/migrationstest"
)

// NewMigrationsCommand returns the native migration command namespace.
func NewMigrationsCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "migrations",
		Short: "Manage migration plans, files, and revision state",
		Long: `Manage migration plans, files, and revision state.

This is Ptah's native migration namespace. It deliberately uses Ptah-owned
spellings such as "plan" and "up" instead of root-level Atlas-looking paths such as
"migrate diff" or "migrate apply". Atlas-compatible commands live in the
separate ptah-compat binary.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)

	cmd.AddCommand(providerMigrationCommand(migrate.NewMigrateCommand(), "Plan migration SQL from schema differences"))
	cmd.AddCommand(providerMigrationCommand(migrate.NewMigrateGenerateCommand(), "Generate migration files from schema differences"))
	cmd.AddCommand(migrationCommand(migrate.NewMigrateCreateCommand(), "Create empty migration files for manual SQL"))
	// Registered with its own help. The text beside the flags is the one that
	// says which of them gate the generated migration, and a namespace summary
	// written apart from them said the command gated nothing while it refused
	// destructive and protected-table changes.
	cmd.AddCommand(providercommand.Configure(migratedata.NewMigrateDataCommand(), cmdutil.Fail))
	cmd.AddCommand(providerMigrationCommand(migrationsimport.NewMigrationsImportCommand(), "Import migrations from another tool"))
	cmd.AddCommand(migrationCommand(migrationspush.NewMigrationsPushCommand(), "Push a migration directory to an OCI registry"))
	cmd.AddCommand(migrationspull.NewMigrationsPullCommand())
	cmd.AddCommand(providerMigrationCommand(migrateup.NewMigrateUpCommand(), "Run pending migrations"))
	cmd.AddCommand(providerMigrationCommand(migratedown.NewMigrateDownCommand(), "Roll back migrations"))
	cmd.AddCommand(migraterollout.NewRolloutCommand())
	cmd.AddCommand(providerMigrationCommand(migratestatus.NewMigrateStatusCommand(), "Show migration status"))
	// Registered with its own help, which states the exit status a gate reads.
	cmd.AddCommand(providercommand.Configure(migrationsdrift.NewMigrationsDriftCommand(), reportProviderFailure))
	cmd.AddCommand(migrationCommand(migratels.NewMigrateLsCommand(), "List the migration files in a directory"))
	cmd.AddCommand(migrationCommand(migrateshow.NewMigrateShowCommand(), "Print the SQL of one or more migrations"))
	cmd.AddCommand(providerMigrationCommand(migratebaseline.NewMigrateBaselineCommand(), "Record existing migrations as applied"))
	cmd.AddCommand(providerMigrationCommand(migratetag.NewMigrateTagCommand(), "Record, list, or remove a migration tag"))
	cmd.AddCommand(providerMigrationCommand(
		migratelog.NewMigrateLogCommand(),
		"Show the recorded history of migration operations"))
	cmd.AddCommand(providerMigrationCommand(migrateset.NewMigrateSetCommand(), "Set the revision boundary to a version"))
	cmd.AddCommand(providerMigrationCommand(
		migratecheckpoint.NewMigrateCheckpointCommand(),
		"Squash history into a checkpoint"))
	cmd.AddCommand(providerMigrationCommand(migraterepair.NewMigrateRepairCommand(), "Repair migration revision metadata"))
	cmd.AddCommand(migrationCommand(migratehash.NewMigrateHashCommand(), "Write or update migration directory integrity"))
	cmd.AddCommand(providerMigrationCommand(migratevalidate.NewMigrateValidateCommand(), "Validate migration directory integrity"))
	// Lint reports a provider that did not start in its own error report,
	// which has more formats than text and json and honors --fail-on.
	cmd.AddCommand(providercommand.Configure(
		migrationCommand(lint.NewLintCommand(), "Lint migration files"),
		lint.ReportSetupFailure,
	))
	cmd.AddCommand(providerMigrationCommand(migrateedit.NewMigrateEditCommand(), "Edit a migration and re-hash"))
	cmd.AddCommand(providerMigrationCommand(
		migraterebase.NewMigrateRebaseCommand(),
		"Move a migration to the end of history"))
	cmd.AddCommand(providerMigrationCommand(migraterm.NewMigrateRmCommand(), "Delete a migration and re-hash"))
	cmd.AddCommand(providercommand.Configure(migrationstest.NewMigrationsTestCommand(), reportProviderFailure))

	return cmd
}

func migrationCommand(cmd *cobra.Command, short string) *cobra.Command {
	cmd.Short = short
	return cmd
}
