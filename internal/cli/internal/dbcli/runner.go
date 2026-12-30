package dbcli

import (
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"ptah.run/core/lintext"
	"ptah.run/migration/migrator"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/cli/internal/migrateflags"
)

// RegisterRunnerFlag registers --runner, the tool the migration directory is
// written for ([migrateflags.Runner]). Every command that reads it registers
// it here, so the name, the default and the help cannot drift apart.
func RegisterRunnerFlag(flags *pflag.FlagSet, target *string) {
	flags.StringVar(target, migrateflags.RunnerFlag, string(migrateflags.RunnerPtah), migrateflags.RunnerUsage)
}

// ResolveRunner is the runner of a command that registered
// [RegisterRunnerFlag]: --runner when the invocation set it, on the command
// line or through its environment variable, and `migration.runner` in
// ptah.yaml otherwise. A value that names no runner is refused, wherever it
// came from.
//
// `migrations up`, `migrations down`, `migrations lint` and `migrations
// validate` all take the runner from here, so a directory that one of them
// applies the way golang-migrate does is rolled back, judged and validated the
// same way. Each resolves
// it before it reads the migration source, so a malformed value is refused
// before an OCI reference is fetched.
func ResolveRunner(cmd *cobra.Command, flagValue string, projectCfg projectconfig.Config) (migrateflags.Runner, error) {
	value := EffectiveString(cmd, migrateflags.RunnerFlag, flagValue, projectCfg.StringValue(projectconfig.StringMigrationRunner))
	return migrateflags.ParseRunner(value)
}

// ReplayOptions gives shadow replays the same transaction owner as an up run.
func ReplayOptions(runner migrateflags.Runner, opts ...migrator.FSProviderOption) []migrator.FSProviderOption {
	if runner.TransactionOwner() == lintext.TransactionOwnerFile {
		return append(opts, migrator.WithOwnTransactions())
	}
	return opts
}
