package migrations_test

import (
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/spf13/cobra"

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
	"ptah.run/internal/cli/migrations"
	"ptah.run/internal/cli/migrationsdrift"
	"ptah.run/internal/cli/migrationsimport"
	"ptah.run/internal/cli/migrationspull"
	"ptah.run/internal/cli/migrationspush"
	"ptah.run/internal/cli/migrationstest"
)

func TestNewMigrationsCommand_UsesVerbDescriptions(t *testing.T) {
	c := qt.New(t)
	group := migrations.NewMigrationsCommand()
	verbs := []*cobra.Command{
		migrate.NewMigrateCommand(),
		migrate.NewMigrateGenerateCommand(),
		migrate.NewMigrateCreateCommand(),
		migratedata.NewMigrateDataCommand(),
		migrationsimport.NewMigrationsImportCommand(),
		migrationspush.NewMigrationsPushCommand(),
		migrationspull.NewMigrationsPullCommand(),
		migrateup.NewMigrateUpCommand(),
		migratedown.NewMigrateDownCommand(),
		migraterollout.NewRolloutCommand(),
		migratestatus.NewMigrateStatusCommand(),
		migrationsdrift.NewMigrationsDriftCommand(),
		migratels.NewMigrateLsCommand(),
		migrateshow.NewMigrateShowCommand(),
		migratebaseline.NewMigrateBaselineCommand(),
		migratetag.NewMigrateTagCommand(),
		migratelog.NewMigrateLogCommand(),
		migrateset.NewMigrateSetCommand(),
		migratecheckpoint.NewMigrateCheckpointCommand(),
		migraterepair.NewMigrateRepairCommand(),
		migratehash.NewMigrateHashCommand(),
		migratevalidate.NewMigrateValidateCommand(),
		lint.NewLintCommand(),
		migrateedit.NewMigrateEditCommand(),
		migraterebase.NewMigrateRebaseCommand(),
		migraterm.NewMigrateRmCommand(),
		migrationstest.NewMigrationsTestCommand(),
	}
	c.Assert(group.Commands(), qt.HasLen, len(verbs))
	for _, verb := range verbs {
		t.Run(verb.Name(), func(t *testing.T) {
			c := qt.New(t)
			registered, _, err := group.Find([]string{verb.Name()})
			c.Assert(err, qt.IsNil)
			c.Assert(registered.Long, qt.Equals, verb.Long)
		})
	}
}
