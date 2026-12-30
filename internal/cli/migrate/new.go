package migrate

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/editor"
	"ptah.run/internal/migrateops"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/pathguard"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrationfile"
)

const (
	newMigrationsDirFlag = "migrations-dir"
	newDirFormatFlag     = "dir-format"
	newNameFlag          = "name"
	newEditFlag          = "edit"
	newEditorFlag        = "editor"
)

func NewMigrateCreateCommand() *cobra.Command {
	var dirFormat string
	cmd := &cobra.Command{
		Use:   "create [name]",
		Short: "Create empty migration files for manual SQL",
		Long: `Create empty migration files for manual SQL authoring.

With --dir-format auto, the command follows the directory layout. A new
directory gets timestamped .up.sql and .down.sql files using
Ptah's paired migration naming convention. With --dir-format atlas it writes a
single Atlas-style .sql file and updates atlas.sum. With --edit it opens the
created files in $VISUAL, $EDITOR, or --editor before reporting them, and
refreshes atlas.sum afterwards for Atlas-format directories.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return migrateNewCommand(cmd, args, dirFormat)
		},
	}

	flags := cmd.Flags()
	flags.String(newMigrationsDirFlag, "", "Directory receiving generated migration files (required)")
	flags.StringVar(&dirFormat, newDirFormatFlag, string(migrationfile.DirFormatAuto), "Migration directory format: auto, ptah, or atlas")
	flags.String(newNameFlag, "", "Migration name; optional when [name] is provided")
	flags.Bool(newEditFlag, false, "Open the created migration files in an editor (atlas.sum is refreshed for Atlas-format directories)")
	flags.String(newEditorFlag, "", "Editor command used with --edit (defaults to $VISUAL, then $EDITOR)")

	cmdutil.ConfigureCommandArgs(cmd, cobra.MaximumNArgs(1))
	return cmd
}

//nolint:gocyclo // Directory format and file naming must agree before the first write.
func migrateNewCommand(cmd *cobra.Command, args []string, dirFormatValue string) error {
	policy, err := migrationintegrity.Resolve()
	if err != nil {
		return err
	}
	migrationsDir, err := cmd.Flags().GetString(newMigrationsDirFlag)
	if err != nil {
		return err
	}
	name, err := cmd.Flags().GetString(newNameFlag)
	if err != nil {
		return err
	}
	edit, err := cmd.Flags().GetBool(newEditFlag)
	if err != nil {
		return err
	}
	editorCmd, err := cmd.Flags().GetString(newEditorFlag)
	if err != nil {
		return err
	}
	if cmdflags.SetOnCommandLine(cmd.Flags(), newEditorFlag) && !edit {
		return fmt.Errorf("--editor requires --edit")
	}
	if len(args) > 0 {
		if strings.TrimSpace(name) != "" {
			return fmt.Errorf("migration name must be provided either as an argument or --name, not both")
		}
		name = args[0]
	}

	if strings.TrimSpace(migrationsDir) == "" {
		return fmt.Errorf("migrations directory is required")
	}
	dirFormat, err := migrationfile.ParseDirFormat(dirFormatValue)
	if err != nil {
		return err
	}
	migrationsDir, err = pathguard.ResolveCLIPath(migrationsDir)
	if err != nil {
		return fmt.Errorf("invalid migrations directory: %w", err)
	}

	dirFormat, err = migrateops.AppendFormat(migrationsDir, dirFormat)
	if err != nil {
		return err
	}
	if strings.TrimSpace(name) == "" && dirFormat != migrationfile.DirFormatAtlas {
		return fmt.Errorf("migration name is required")
	}
	var authorized fs.FS
	if dirFormat == migrationfile.DirFormatAtlas {
		authorized, err = migrationintegrity.AuthorizeAppend(migrationsDir, dirFormat, policy, cmd.ErrOrStderr())
		if err != nil {
			return err
		}
	}
	files, err := generator.GenerateEmptyMigration(generator.EmptyMigrationOptions{
		AuthorizedMigrationsFS: authorized,
		MigrationName:          name,
		OutputDir:              migrationsDir,
		DirFormat:              dirFormat,
	})
	if err != nil {
		return err
	}
	pair := files.Files[0]
	if edit {
		if err := editCreatedMigration(cmd.Context(), pair, editorCmd, migrationsDir, dirFormat); err != nil {
			return err
		}
	}

	out := cmd.OutOrStdout()
	if pair.DownFile == "" {
		fmt.Fprintf(out, "Generated empty migration file:\n")
		fmt.Fprintf(out, "SQL:  %s\n", pair.UpFile)
		return nil
	}
	fmt.Fprintf(out, "Generated empty migration files:\n")
	fmt.Fprintf(out, "UP:   %s\n", pair.UpFile)
	fmt.Fprintf(out, "DOWN: %s\n", pair.DownFile)
	return nil
}

// editCreatedMigration opens the just-created files in the resolved editor.
// Editing changes content the Atlas-format create path has already hashed into
// atlas.sum, so for Atlas-format directories the checksum is refreshed
// afterwards; ptah-format create does not maintain a checksum file, so there is
// nothing to refresh.
func editCreatedMigration(
	ctx context.Context,
	pair generator.MigrationFilePair,
	editorCmd,
	migrationsDir string,
	dirFormat migrationfile.DirFormat,
) error {
	err := editor.Open(ctx, editorCmd, pair.UpFile, pair.DownFile)
	if errors.Is(err, editor.ErrNoEditor) {
		return fmt.Errorf("%w, or pass --editor", err)
	}
	if err != nil {
		return err
	}
	if dirFormat != migrationfile.DirFormatAtlas {
		return nil
	}
	if _, err := migrateops.Rehash(migrationsDir, dirFormat); err != nil {
		return fmt.Errorf("refresh atlas.sum after editing: %w", err)
	}
	return nil
}
