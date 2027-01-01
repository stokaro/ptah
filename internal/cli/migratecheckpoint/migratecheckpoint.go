// Package migratecheckpoint implements `ptah migrations checkpoint`, which
// squashes a migration directory's history into a cumulative-schema checkpoint.
package migratecheckpoint

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/editor"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/dblock"
	"ptah.run/internal/migratesum"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/migrationversion"
	"ptah.run/internal/migrationwrite"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

const (
	migrationsFlag           = "migrations-dir"
	shadowDBFlag             = "shadow-db"
	dialectFlag              = "dialect"
	descriptionFlag          = "description"
	tagFlag                  = "tag"
	versionFlag              = "version"
	dryRunFlag               = "dry-run"
	dirFormatFlag            = "dir-format"
	qualifierFlag            = "qualifier"
	editFlag                 = "edit"
	editorFlag               = "editor"
	migrationLockTimeoutFlag = "migration-lock-timeout"
	dataTableFlag            = "data-table"
)

type options struct {
	runner               string
	configPath, atlasEnv string
	migrationsDir        string
	shadowDB             string
	replay               dbcli.ReplayFlags
	dialect              string
	description          string
	tag                  string
	version              string
	dryRun               bool
	dirFormat            string
	schemas              string
	connectTimeout       string
	qualifier            string
	edit                 bool
	editor               string
	migrationLockTimeout string
	dataTables           []string
	migrationsEngine     string
	exclude              []string
}

// NewMigrateCheckpointCommand returns the `checkpoint` command.
func NewMigrateCheckpointCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "checkpoint",
		Short: "Squash migration history into a cumulative-schema checkpoint",
		Long: `Write a checkpoint migration that captures the full cumulative schema at the
current version.

The entire migration directory is replayed on a fresh shadow database, the
resulting schema is introspected, and a checkpoint migration is written. A fresh
database then bootstraps from the newest checkpoint instead of replaying all
history, while an already-migrated database ignores it.

--dir-format selects the checkpoint convention:

  ptah   a reversible pair, NNNNNNNNNN_description.checkpoint.up.sql and
         .checkpoint.down.sql, with ptah.sum refreshed (default)
  atlas  a single up-only file, <version>_description.sql whose first line is
         the "-- atlas:checkpoint" directive, with atlas.sum refreshed

--tag names an atlas checkpoint. The tag stands after the directive, as in
"-- atlas:checkpoint v1.0", and the file name does not change. The ptah pair has
no place for one.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return migrateCheckpointCommand(cmd, args, &opts)
		},
	}
	registerFlags(cmd, &opts)
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

func registerFlags(cmd *cobra.Command, opts *options) {
	flags := cmd.Flags()
	flags.StringVar(&opts.migrationsDir, migrationsFlag, "./migrations", "Directory containing migration files")
	flags.StringVar(&opts.shadowDB, shadowDBFlag, "", "Ephemeral shadow database URL the directory is replayed into (required)")
	dbcli.RegisterShadowReplayFlags(flags, &opts.replay)
	dbcli.RegisterRunnerFlag(flags, &opts.runner)
	flags.StringVar(&opts.dialect, dialectFlag, "", "Database dialect; inferred from the shadow database when omitted")
	flags.StringVar(&opts.description, descriptionFlag, "checkpoint", "Checkpoint description used in the file name")
	flags.StringVar(&opts.tag, tagFlag, "", "Tag stored after the checkpoint directive of an atlas-format checkpoint, such as v1.0")
	// Explicit-only. PTAH_TAG names the tag of a pushed artifact, and a shell
	// that exports it must not name every checkpoint after it.
	_ = cmdflags.DisableEnvBinding(flags, tagFlag)
	flags.StringVar(&opts.version, versionFlag, "", "Checkpoint version; defaults to one above the newest migration")
	flags.BoolVar(&opts.dryRun, dryRunFlag, false, "Print the checkpoint SQL instead of writing files")
	dbcli.RegisterConfigFlag(flags, &opts.configPath)
	dbcli.RegisterProjectEnvFlag(flags)
	flags.StringVar(&opts.atlasEnv, "atlas-env", "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	flags.StringVar(&opts.dirFormat, dirFormatFlag, string(migrationfile.DirFormatPtah), "Migration directory format")
	flags.StringVar(&opts.qualifier, qualifierFlag, "", "Qualify every object in the checkpoint with a custom schema qualifier (single-schema checkpoints only)")
	flags.BoolVar(&opts.edit, editFlag, false, "Open the written checkpoint files in an editor before reporting them (the directory checksum is refreshed afterwards)")
	flags.StringVar(&opts.editor, editorFlag, "", "Editor command used with --edit (defaults to $VISUAL, then $EDITOR)")
	flags.StringVar(&opts.migrationLockTimeout, migrationLockTimeoutFlag, "", "Maximum time to wait for the shadow database's migration advisory lock during the replay (for example 10s). Empty waits indefinitely.")
	flags.StringArrayVar(&opts.dataTables, dataTableFlag, nil, "Reference table whose rows the checkpoint carries, as table or schema.table (repeatable); the rows are read at the checkpoint's own version")
	flags.StringArrayVar(&opts.exclude, dbcli.ExcludeFlagName, nil, "Schema objects to exclude from the checkpoint (Atlas-style selectors)")
	// Explicit-only. PTAH_EXCLUDE keeps objects out of a plan, and a checkpoint
	// that leaves one out replaces the migrations that create it: every database
	// built from the checkpoint lacks it.
	_ = cmdflags.DisableEnvBinding(flags, dbcli.ExcludeFlagName)
	dbcli.RegisterSchemasFlag(flags, &opts.schemas)
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterShadowMigrationsEngineFlag(flags, &opts.migrationsEngine)
}

//nolint:gocyclo // The connected and directory paths share checkpoint publication checks.
func migrateCheckpointCommand(cmd *cobra.Command, _ []string, opts *options) error {
	// First, because it attaches the replay answers to the context every later
	// step reads.
	if err := opts.replay.Attach(cmd); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	project, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return err
	}
	runner, err := dbcli.ResolveRunner(cmd, opts.runner, project)
	if err != nil {
		return err
	}
	opts.migrationsDir, err = dbcli.EffectiveMigrationDir(cmd, migrationsFlag, opts.migrationsDir, project)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.atlasEnv = dbcli.EffectiveString(cmd, "atlas-env", opts.atlasEnv, project.StringValue(projectconfig.StringEnvName))
	opts.dirFormat = dbcli.EffectiveString(cmd, dirFormatFlag, opts.dirFormat, project.StringValue(projectconfig.StringMigrationFormat))
	ctx := cmd.Context()
	out := cmd.OutOrStdout()
	integrityPolicy, err := migrationintegrity.Resolve()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	if err := sqlitevirtual.ValidateToggle(opts.dialect); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if opts.shadowDB == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("a shadow database URL is required (--%s)", shadowDBFlag))
	}
	shadowDialect := opts.dialect
	if resolvedDialect, dialectErr := atlasurl.DialectFromURL(opts.shadowDB); dialectErr == nil {
		shadowDialect = resolvedDialect
	}
	if err := sqlitevirtual.ValidateToggle(shadowDialect); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if opts.migrationsDir == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("migrations directory is required"))
	}

	dirFormat, err := migrationfile.ParseDirFormat(opts.dirFormat)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// Checkpoints are written in the ptah two-file convention
	// (NNNNNNNNNN_name.checkpoint.up.sql / .down.sql plus ptah.sum) or in the
	// Atlas convention (<version>_name.sql carrying the `-- atlas:checkpoint`
	// directive, plus atlas.sum). "auto" selects neither: it is a READ-side
	// probe, and writing under it would have to guess which convention and
	// which integrity file the directory wants, leaving a mixed-format
	// directory with a stale sum. Refuse it up front rather than reporting
	// success and corrupting the directory.
	if dirFormat == migrationfile.DirFormatAuto {
		return cmdutil.Fail(cmd, fmt.Errorf(
			"checkpoint cannot write under --%s=%s: name the target convention with %s or %s",
			dirFormatFlag, migrationfile.DirFormatAuto,
			migrationfile.DirFormatPtah, migrationfile.DirFormatAtlas,
		))
	}
	if err := checkTag(opts.tag, dirFormat); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := checkIntegrityFileConflict(opts.migrationsDir, dirFormat); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The shared integrity gate, before the replay and before the write.
	//
	// Checkpoint is the worst place in the class to leave ungated. It replays
	// the whole history onto the shadow database and then writes what it
	// OBSERVED there into a new migration under a FRESH ptah.sum, so a tampered
	// migration does not merely execute once — it is baked into a checkpoint
	// that verifies clean afterwards, and every later `migrations validate` on
	// the directory reports no drift. That is the laundering shape
	// stokaro/ptah#1095 closed on the compat surface, where `migrate import`
	// rewrote a directory `migrate apply` refuses.
	migrationsFS, err := migrationsnapshot.CaptureExistingDirectory(opts.migrationsDir)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("capture migration directory: %w", err))
	}
	if _, err := migrationintegrity.GateWithPolicy(
		cmd.Context(), cmd.ErrOrStderr(), migrationsFS, dirFormat, integrityPolicy, migrationintegrity.Options{},
	); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	connectTimeout, err := dbcli.ProjectConnectTimeout(cmd, opts.connectTimeout, project)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	schemas, err := dbcli.EffectiveSchemas(cmd, opts.schemas, project.SchemasValue(), opts.shadowDB)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	lockSetting := project.StringValue(projectconfig.StringMigrationMigrationLockTimeout)
	opts.migrationLockTimeout = dbcli.EffectiveString(cmd, migrationLockTimeoutFlag, opts.migrationLockTimeout, lockSetting)
	migrationLockTimeout, err := migrateflags.ParseMigrationLockTimeout(opts.migrationLockTimeout)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	warnUnlockableShadowDialect(cmd, opts)
	// Both edit preconditions are checked before the replay, not after the
	// files are written: the replay drops and rebuilds the shadow database, and
	// a run that is going to refuse must not pay for that or leave a checkpoint
	// behind that nobody could edit.
	if err := checkEditPreconditions(cmd, opts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	version, err := resolveCheckpointVersion(opts.version, opts.migrationsDir, dirFormat)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	// Provisioned here, after every refusal decidable from the flags and the
	// directory, so a run that was going to be refused never starts a
	// container. A directly connectable URL passes through untouched.
	shadowDB, releaseShadow, err := dbcli.ResolveShadowDB(ctx, opts.shadowDB)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer releaseShadow()
	runtime, err := engineruntime.Resolve(ctx)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	upSQL, downSQL, err := generator.GenerateCheckpointFromShadow(ctx, generator.CheckpointFromShadowOptions{
		Runtime:              runtime,
		ShadowDatabaseURL:    shadowDB,
		MigrationsDir:        opts.migrationsDir,
		MigrationsFS:         migrationsFS,
		Dialect:              opts.dialect,
		DataTables:           opts.dataTables,
		Schemas:              schemas,
		ProviderOptions:      dbcli.ReplayOptions(runner, migrator.WithMigrationDirFormat(dirFormat), migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: opts.atlasEnv})),
		ConnectTimeout:       connectTimeout,
		MigrationLockTimeout: migrationLockTimeout,
		SchemaQualifier:      opts.qualifier,
		Trust:                dbcli.ShadowReplayTrust(cmd.Context()),
		Diagnostics:          cmd.ErrOrStderr(),
		MigrationsEngine:     opts.migrationsEngine,
		Exclude:              opts.exclude,
	})
	if err != nil {
		return err
	}

	if dirFormat == migrationfile.DirFormatAtlas {
		return writeAtlasCheckpoint(cmd, out, opts, version, upSQL, migrationsFS)
	}

	if opts.dryRun {
		upName := migrationfile.CheckpointFileName(version, opts.description, "up")
		downName := migrationfile.CheckpointFileName(version, opts.description, "down")
		fmt.Fprintf(out, "-- checkpoint version %d (dry run, no files written)\n\n-- %s\n%s\n\n-- %s\n%s\n",
			version, upName, upSQL, downName, downSQL)
		return nil
	}

	upPath, downPath, err := generator.WriteCheckpointFilesWithOptions(
		opts.migrationsDir,
		version,
		opts.description,
		upSQL,
		downSQL,
		generator.CheckpointWriteOptions{AuthorizedMigrationsFS: migrationsFS},
	)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := editWrittenCheckpoint(cmd, opts, dirFormat, migrationsFS, upPath, downPath); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	fmt.Fprintf(out, "Wrote checkpoint version %d:\n  %s\n  %s\n", version, upPath, downPath)
	return nil
}

// warnUnlockableShadowDialect says so when a lock timeout was asked for on a
// shadow database whose dialect implements no advisory locking (SQLite, and
// ClickHouse), where the replay takes no lock and the timeout therefore bounds
// nothing.
//
// Silence would be the worse answer: an operator who set a bound would believe
// concurrent replays against one shadow database are serialized. The same
// disclosure exists on `schema apply` for the same reason.
//
// It is emitted only for a configured timeout, so an ordinary SQLite
// checkpoint stays quiet, and on stderr, so it never contaminates the
// checkpoint SQL a --dry-run writes to stdout.
func warnUnlockableShadowDialect(cmd *cobra.Command, opts *options) {
	if !cmd.Flags().Changed(migrationLockTimeoutFlag) && opts.migrationLockTimeout == "" {
		return
	}
	dialect := opts.dialect
	if dialect == "" {
		// A URL Ptah cannot classify is not evidence either way, so an error
		// here means no claim is made rather than a wrong one.
		dialect, _ = atlasurl.DialectFromURL(opts.shadowDB)
	}
	if dialect == "" || dblock.Supported(dialect) {
		return
	}
	fmt.Fprintf(cmd.ErrOrStderr(),
		"note: migration locking is not supported for dialect %q; --%s is ignored and the checkpoint replay proceeds without a lock\n",
		dialect, migrationLockTimeoutFlag,
	)
}

// checkEditPreconditions refuses an --edit run that could not finish, before
// any database work happens.
//
// Two conditions can make an editor session impossible, and both are silent
// failures if left to the editor itself: no editor is configured (the run would
// write a checkpoint and then stop), and no terminal is attached (an
// interactive editor started without one blocks forever, which in CI is
// indistinguishable from a hang). Refusing up front turns both into an exit
// code and a message.
//
// The sibling `ptah migrations create --edit` deliberately keeps its existing
// behavior; changing it is a separate change with its own blast radius.
func checkEditPreconditions(cmd *cobra.Command, opts *options) error {
	if !opts.edit {
		if opts.editor != "" {
			return fmt.Errorf("--%s requires --%s", editorFlag, editFlag)
		}
		return nil
	}
	if _, err := editor.Resolve(opts.editor); err != nil {
		if errors.Is(err, editor.ErrNoEditor) {
			return fmt.Errorf("%w, or pass --%s", err, editorFlag)
		}
		return err
	}
	return editor.RequireInteractive(cmd.InOrStdin())
}

// editWrittenCheckpoint opens the checkpoint files just written and refreshes
// the directory's integrity file, because editing changes bytes the write path
// already hashed. Both conventions maintain a sum (ptah.sum, atlas.sum), so the
// refresh is unconditional here, unlike on `migrations create`, where the ptah
// path maintains none.
func editWrittenCheckpoint(
	cmd *cobra.Command,
	opts *options,
	dirFormat migrationfile.DirFormat,
	authorizedMigrations fs.FS,
	paths ...string,
) error {
	if !opts.edit {
		return nil
	}
	writer, err := migrationwrite.OpenMigrationWriter(nil, opts.migrationsDir)
	if err != nil {
		return fmt.Errorf("open migration directory before editing checkpoint: %w", err)
	}
	defer func() { _ = writer.Close() }()
	authorization, err := migrationintegrity.AuthorizeCheckpointEdit(
		cmd.Context(),
		writer,
		dirFormat,
		authorizedMigrations,
		paths...,
	)
	if err != nil {
		return fmt.Errorf("authorize checkpoint edit: %w", err)
	}
	if err := editor.Open(cmd.Context(), opts.editor, paths...); err != nil {
		return err
	}
	if err := migrationintegrity.RefreshEditedCheckpointIntegrity(
		cmd.Context(),
		writer,
		authorization,
	); err != nil {
		return fmt.Errorf("refresh %s after editing: %w", integrityFileName(dirFormat), err)
	}
	return nil
}

func integrityFileName(dirFormat migrationfile.DirFormat) string {
	if dirFormat == migrationfile.DirFormatAtlas {
		return migratesum.AtlasFileName
	}
	return migratesum.FileName
}

// writeAtlasCheckpoint emits the Atlas single-file checkpoint convention. The
// down body the generator produced is deliberately discarded: the Atlas format
// is up-only and measured Atlas checkpoints have no down file, so writing one
// would put a file in the directory that Atlas cannot read.
func writeAtlasCheckpoint(
	cmd *cobra.Command,
	out io.Writer,
	opts *options,
	version int64,
	upSQL string,
	migrationsFS fs.FS,
) error {
	writeOptions := generator.CheckpointWriteOptions{AuthorizedMigrationsFS: migrationsFS, Tag: opts.tag}
	if opts.dryRun {
		name, contents, err := generator.RenderAtlasCheckpoint(version, opts.description, upSQL, writeOptions)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		fmt.Fprintf(out, "-- checkpoint version %d (dry run, no files written)\n\n-- %s\n%s", version, name, contents)
		return nil
	}

	written, err := generator.WriteAtlasCheckpointFileWithOptions(
		opts.migrationsDir,
		version,
		opts.description,
		upSQL,
		writeOptions,
	)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := editWrittenCheckpoint(cmd, opts, migrationfile.DirFormatAtlas, migrationsFS, written); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	fmt.Fprintf(out, "Wrote checkpoint version %d:\n  %s\n", version, written)
	return nil
}

// checkTag refuses a tag the checkpoint cannot carry, before the history is
// replayed.
func checkTag(tag string, dirFormat migrationfile.DirFormat) error {
	if tag == "" {
		return nil
	}
	if dirFormat != migrationfile.DirFormatAtlas {
		return fmt.Errorf("--%s needs --%s=%s: a %s checkpoint stores no tag; name it with --%s",
			tagFlag, dirFormatFlag, migrationfile.DirFormatAtlas, dirFormat, descriptionFlag)
	}
	_, _, err := generator.RenderAtlasCheckpoint(0, "", "", generator.CheckpointWriteOptions{Tag: tag})
	return err
}

// checkIntegrityFileConflict refuses to write a checkpoint whose convention
// would leave the directory carrying a second integrity file.
//
// Each format refreshes its own sum: ptah writes ptah.sum, atlas writes
// atlas.sum. A directory holding both is ambiguous — `--dir-format auto`
// refuses to read it at all ("both ptah.sum and atlas.sum exist") — and the
// checkpoint command would otherwise exit 0 and surface the damage on some
// later command instead. Writing the checkpoint is the step that creates the
// second file, so it is the step that refuses.
func checkIntegrityFileConflict(migrationsDir string, dirFormat migrationfile.DirFormat) error {
	writes, foreign := migratesum.AtlasFileName, migratesum.FileName
	if dirFormat == migrationfile.DirFormatPtah {
		writes, foreign = migratesum.FileName, migratesum.AtlasFileName
	}
	switch _, err := os.Stat(filepath.Join(migrationsDir, foreign)); {
	case err == nil:
		return fmt.Errorf(
			"cannot write %s-format checkpoint files into a directory that already has %s: it would leave both %s and %s behind, which --%s=%s refuses to read; re-hash the directory into one format first",
			dirFormat, foreign, foreign, writes, dirFormatFlag, migrationfile.DirFormatAuto,
		)
	case !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("failed to inspect migrations directory: %w", err)
	}
	return checkPtahFileConflict(migrationsDir, dirFormat)
}

// checkPtahFileConflict refuses an Atlas-format checkpoint in a directory that
// holds ptah-convention migration files, whether or not it has been hashed.
//
// The integrity-file check above only catches directories somebody already ran
// `migrations hash` on. An unhashed ptah directory has neither sum file, so it
// passes that check — and then the two auto-mode rules disagree about the
// result forever: discovery prefers the ptah files and never sees the
// checkpoint, while verification finds the atlas.sum this command wrote and
// reports the directory as valid. The checkpoint ends up permanently invisible
// and permanently integrity-covered, which is worse than either failure alone.
//
// The test is content-shaped, so it holds for both. A ptah file name carries a
// direction component that migrationfile.ParseFileName requires, so a pure Atlas
// directory yields zero matches and never trips this.
//
// The converse (Atlas-shaped files under --dir-format=ptah) is NOT symmetric
// and is deliberately not checked here: the Atlas name grammar also accepts
// ptah's own `NNNNNNNNNN_name.up.sql`, so every ptah directory would match it
// and the guard would refuse the format's ordinary use.
func checkPtahFileConflict(migrationsDir string, dirFormat migrationfile.DirFormat) error {
	if dirFormat != migrationfile.DirFormatAtlas {
		return nil
	}
	ptahFile, err := firstPtahFile(os.DirFS(migrationsDir))
	if err != nil {
		return fmt.Errorf("failed to inspect migrations directory: %w", err)
	}
	if ptahFile == "" {
		return nil
	}
	return fmt.Errorf(
		"cannot write %s-format checkpoint files into a directory that holds ptah-format migrations (%s): "+
			"the checkpoint would be invisible to format auto-detection, which reads the ptah files instead; "+
			"convert the directory first or pass --%s=%s",
		dirFormat, ptahFile, dirFormatFlag, migrationfile.DirFormatPtah,
	)
}

// firstPtahFile returns the first file under fsys, in walk order, whose base
// name is a ptah migration file name, or "" when none is. A file in a
// subdirectory counts, as the Ptah format reads it. It reads names rather than
// the directory: the Ptah-format reading refuses a directory that also holds
// Atlas files, which is the directory this guard exists to refuse.
func firstPtahFile(fsys fs.FS) (string, error) {
	var found string
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if _, err := migrationfile.ParseFileName(path.Base(p)); err != nil {
			return nil
		}
		found = p
		return fs.SkipAll
	})
	return found, err
}

// maxMigrationVersion is the largest value the 10-digit NNNNNNNNNN file-name
// prefix can hold. A larger version would produce a file name the migration
// parser cannot recognize, so the checkpoint would be silently invisible.
const maxMigrationVersion = migrationversion.PtahMax

// ptahVersionWidth is the digit count of a ptah migration file-name prefix.
// Atlas auto-detection deliberately refuses a suffixless Atlas name whose
// version is exactly this wide, because it cannot be told apart from a ptah
// name. An Atlas checkpoint at such a version is therefore invisible to any
// reader that has not been told the format explicitly — the same silent-
// invisibility failure maxMigrationVersion guards on the ptah side.
const ptahVersionWidth = 10

// resolveCheckpointVersion returns the checkpoint version.
//
// Without --version the default depends on the target convention. The ptah
// format counts: one above the newest migration. The Atlas format timestamps,
// as Atlas itself was measured to do. Either way the checkpoint must sort
// after every migration the replay covered, so that a fresh database runs the
// checkpoint alone.
//
// The two rules are combined rather than trusted individually: the timestamp
// is only used when it already outranks the whole history, and otherwise falls
// back to the counter. [generator.ResolveAtlasCheckpointVersion] scans only the
// top level, while the replay and the reader recurse, so on a directory with a
// nested future-dated migration the timestamp alone sorts BELOW a file whose
// SQL the checkpoint already contains — the fresh database would then run the
// checkpoint and replay that migration on top of it, which is the double-apply
// of stokaro/ptah#954. `latest` here comes from the recursive walk, so it sees
// what the timestamp cannot.
//
// An explicit --version must be a positive value that fits the format's
// file-name shape and is above every existing migration — otherwise the
// checkpoint would overwrite history, collide with an ordinary migration, or
// fail to squash it — so those are rejected up front rather than producing a
// directory that only breaks on a later command.
func resolveCheckpointVersion(explicit, migrationsDir string, dirFormat migrationfile.DirFormat) (int64, error) {
	// The checkpoint sorts above every migration, a file of any native
	// migration format included.
	files, err := migrationfile.Reading{Format: dirFormat, AnyMigrationFormat: true}.Discover(os.DirFS(migrationsDir))
	if err != nil {
		return 0, fmt.Errorf("failed to scan migrations directory: %w", err)
	}
	version, err := checkpointVersion(explicit, migrationsDir, dirFormat, files)
	if err != nil {
		return 0, err
	}
	if dirFormat != migrationfile.DirFormatAtlas {
		return version, nil
	}
	var last string
	var latest int64
	for _, file := range files {
		if !file.Repeatable {
			last = max(last, file.Path)
			latest = max(latest, file.Version)
		}
	}
	if next, ok := migrationversion.AtlasAfter(last, version); ok && (explicit == "" || next == version) {
		return next, nil
	}
	advice := "and no number sorts after it, since a checkpoint file name starts with its version"
	if migrationfile.AtlasKeyedByPosition(files) {
		latest = 0
	}
	if floor, err := migrationversion.Advance(latest, migrationfile.DirFormatAtlas); err == nil {
		if next, ok := migrationversion.AtlasAfter(last, floor); ok {
			advice = fmt.Sprintf("such as %d", next)
		}
	}
	return 0, fmt.Errorf(
		"a checkpoint at version %d sorts before %s, the last file in file-name order, and this Atlas directory runs "+
			"its files in that order, so the checkpoint would run before a migration it squashes; "+
			"a checkpoint version must sort after %s, %s",
		version, last, last, advice,
	)
}

// keyedByPosition identifies histories where the row key is independent of
// the number in the file name.
func keyedByPosition(dirFormat migrationfile.DirFormat, files []migrationfile.File) bool {
	return dirFormat == migrationfile.DirFormatAtlas && migrationfile.AtlasKeyedByPosition(files)
}

func checkpointVersion(explicit, migrationsDir string, dirFormat migrationfile.DirFormat, files []migrationfile.File) (int64, error) {
	var latest int64
	for _, file := range files {
		if file.Version > latest {
			latest = file.Version
		}
	}

	atlas := dirFormat == migrationfile.DirFormatAtlas

	if explicit == "" {
		if atlas {
			if version := generator.ResolveAtlasCheckpointVersion(migrationsDir); version > latest {
				return version, nil
			}
			return migrationversion.Advance(latest, migrationfile.DirFormatAtlas)
		}
		return migrationversion.Advance(latest, migrationfile.DirFormatPtah)
	}

	version, err := strconv.ParseInt(explicit, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid --%s value %q: %w", versionFlag, explicit, err)
	}
	if version <= 0 {
		return 0, fmt.Errorf("invalid --%s value %d: must be a positive version", versionFlag, version)
	}
	if atlas {
		// The rendered value, not the flag text: the file name is written with
		// %d, so `--version 01234567890` renders as 1234567890 — exactly the
		// ten-digit name this guard exists to prevent, while len(explicit) is
		// eleven.
		if rendered := strconv.FormatInt(version, 10); len(rendered) == ptahVersionWidth {
			return 0, fmt.Errorf(
				"invalid --%s value %s: an Atlas checkpoint version of exactly %d digits is indistinguishable from a ptah migration name and is skipped by format auto-detection",
				versionFlag, rendered, ptahVersionWidth,
			)
		}
	} else if version > maxMigrationVersion {
		return 0, fmt.Errorf("invalid --%s value %d: exceeds the maximum migration version %d", versionFlag, version, int64(maxMigrationVersion))
	}
	if version <= latest && !keyedByPosition(dirFormat, files) {
		return 0, fmt.Errorf("invalid --%s value %d: must be above the newest existing migration version %d so the checkpoint covers the whole history", versionFlag, version, latest)
	}
	return version, nil
}
