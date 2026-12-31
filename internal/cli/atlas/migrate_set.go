package atlas

import (
	"fmt"
	"io"
	"io/fs"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasargs"
	"ptah.run/internal/atlasmigrate"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/fsnapshot"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

type atlasMigrateSetOptions struct {
	url             string
	dir             string
	dirFormat       string
	atlasEnv        string
	revisionsSchema string
}

type atlasMigrateSetPreparation struct {
	options atlasMigrateSetOptions
	dir     atlasargs.LocalDir
	format  atlasmigrateimport.Format
	project atlasProject
}

func newAtlasMigrateSetCommand() *cobra.Command {
	opts := atlasMigrateSetOptions{
		dir:       "file://migrations",
		dirFormat: atlasDirFormatDefault,
	}
	cmd := &cobra.Command{
		Use:   "set [flags] [version]",
		Short: "Set migration revision state",
		Long: `Edit Atlas revision metadata to consider every migration through the
given version applied, without executing migration SQL. When revisions exist,
omitting the version syncs to the last file or clears the revisions if the
directory is empty.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runAtlasMigrateSet(cmd, opts, args)
		},
	}
	flags := cmd.Flags()
	flags.StringVarP(&opts.url, "url", "u", "", "Database URL")
	flags.StringVar(&opts.dir, "dir", opts.dir, "Migration directory URL")
	flags.StringVar(&opts.dirFormat, "dir-format", opts.dirFormat, "Migration directory format")
	flags.StringVar(&opts.revisionsSchema, "revisions-schema", "", "Schema for the revision table")
	dbcli.RefuseEmptyHistoryEnv(flags, "revisions-schema", dbcli.OmittedRevisionsSchema)
	cmdutil.ConfigureCommandArgs(cmd, nil)
	return cmd
}

func atlasMigrateSetExactArgs(cmd *cobra.Command, args []string) error {
	if err := cobra.ExactArgs(1)(cmd, args); err != nil {
		return failAtlasCommand(cmd, err)
	}
	return nil
}

//nolint:gocognit,gocyclo // Revision selection and confirmation share the same open connection.
func runAtlasMigrateSet(
	cmd *cobra.Command,
	opts atlasMigrateSetOptions,
	args []string,
) (runErr error) {
	repeatables, err := resolveAtlasRepeatableMigrations()
	if err != nil {
		return failAtlasCommand(cmd, err)
	}
	migrationsEngine, err := migrationsEngineFromEnv()
	if err != nil {
		return failAtlasCommand(cmd, err)
	}
	prepared, err := prepareAtlasMigrateSet(cmd, opts)
	if err != nil {
		return failAtlasCommand(cmd, err)
	}
	defer closeAtlasProject(&prepared.project, &runErr)
	opts = prepared.options
	// No required-flag check on purpose. The pinned community binary v1.3.0 has
	// none here either: an absent --url is opened as the empty string and the
	// client layer answers `sql/sqlclient: missing driver`. Measured, that
	// refusal loses to the checksum gate below -- `migrate set <v> --dir
	// <unhashed>` with no --url prints `checksum file not found` -- so leaving
	// the URL to the gate in front of the connection is also what puts these two
	// diagnostics in the measured order. See internal/cli/atlas/compat_url_diagnostic.go.
	source, err := prepared.project.captureLocal(prepared.dir)
	if err != nil {
		return failAtlasCommand(cmd, fmt.Errorf("atlas migrate set --dir: %w", err))
	}
	captured, err := captureAtlasDirSource(source.FileSystem, prepared.format)
	if err != nil {
		return failAtlasCommand(cmd, fmt.Errorf("atlas migrate set --dir: %w", err))
	}
	// Integrity gate (#974). `migrate set` writes revision rows that declare a
	// directory's history applied, so running it against a directory nothing has
	// verified records a state derived from files that may have drifted.
	// Measured against the pinned community binary v1.3.0, an unhashed or
	// tampered directory is refused here exactly as on `migrate validate`.
	//
	// The refusal deliberately precedes both the database connection and the
	// positional-arity check below: on the community binary a `migrate set` with
	// zero or two positionals against an unhashed directory prints the checksum
	// refusal, not an arity error. Returned bare so the stdout guidance block
	// and the `Error: ...` line land where that binary puts them.
	if err := verifyAtlasApplyChecksum(cmd, captured.gateFS(), prepared.format); err != nil {
		return err
	}
	migrationFS, identity, err := captured.identifiedMigrationFS(source.Display)
	if err != nil {
		return failAtlasCommand(cmd, fmt.Errorf("atlas migrate set --dir: %w", err))
	}
	// Resolved from the same verified snapshot the conversion above reads, and
	// after it, so a directory this build refuses to convert never gets as far
	// as being addressed by token.
	tokens, err := captured.versionTokens()
	if err != nil {
		return failAtlasCommand(cmd, fmt.Errorf("atlas migrate set --dir: %w", err))
	}
	linearity, err := flywayLinearityOperands(captured.gateFS(), prepared.format)
	if err != nil {
		return failAtlasCommand(cmd, fmt.Errorf("atlas migrate set --dir: %w", err))
	}
	sourceVersions := linearity.sourceVersions
	var repeatableFiles []string
	if atlasReadsRepeatables(repeatables, prepared.format) {
		migrationFS, repeatableFiles, err = atlasSetSource(migrationFS)
		if err != nil {
			return failAtlasCommand(cmd, fmt.Errorf("atlas migrate set --dir: %w", err))
		}
	}
	opaque, err := atlasOpaqueVersions(migrationFS, prepared.format)
	if err != nil {
		return failAtlasCommand(cmd, fmt.Errorf("atlas migrate set --dir: %w", err))
	}

	if err := atlasDatabaseURLDiagnostic(contextOrBackground(cmd), opts.url); err != nil {
		return failAtlasCommand(cmd, err)
	}
	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), dbcli.DefaultConnectTimeout)
	defer cancel()
	conn, err := dbschema.ConnectToServer(connectCtx, opts.url)
	if err != nil {
		return failAtlasCommand(cmd, fmt.Errorf("error connecting to database: %w", err))
	}
	defer dbschema.CloseAndWarn(conn)

	// The revisions schema goes as given: the migrator places Atlas's table
	// where Atlas keeps it and refuses a history it would read past, as apply,
	// down and status do.
	setOptions := atlasmigrate.SetOptions{
		Dir:                       source.Display,
		FS:                        migrationFS,
		AtlasEnv:                  opts.atlasEnv,
		MigrationsEngine:          migrationsEngine,
		RevisionsSchema:           opts.revisionsSchema,
		RevisionVersions:          sourceVersions,
		Identity:                  identity,
		RevisionTypes:             linearity.revisionTypes,
		RepeatableVersions:        linearity.repeatableVersions,
		RevisionVersionComparator: atlasMigrateSetRevisionVersionComparator(prepared.format),
		VerbatimDescriptions:      true,
		TextOrder:                 true,
	}
	// The pinned community binary v1.3.0 creates its revision table as soon
	// as it connects, so every refusal below leaves the empty table behind:
	// measured on SQLite for zero and two positionals, `abc`, `0`, and a
	// number or a version string no file carries.
	if err := atlasmigrate.InitializeRevisions(cmd.Context(), conn, setOptions); err != nil {
		return failAtlasCommand(cmd, err)
	}

	// Atlas validates the environment, migration directory, and database
	// connection before the positional version. Binary compatibility tests pin
	// this otherwise surprising diagnostic and side-effect order.
	if len(args) == 0 {
		version := lastAtlasSetVersion(opaque, sourceVersions)
		if r, ok := opaque.keys["R"]; ok && version >= r && len(repeatableFiles) > 0 {
			return failAtlasCommand(cmd, fmt.Errorf("cannot sync revisions: it would record repeatable migrations %s as version R while %s is enabled", strings.Join(repeatableFiles, ", "), atlasRepeatableMigrationsEnvVar))
		}
		result, recorded, err := atlasmigrate.SetIfRecorded(cmd.Context(), conn, version, setOptions)
		if err != nil {
			return failAtlasCommand(cmd, remapAtlasExactIdentityError(err, sourceVersions))
		}
		if !recorded {
			return atlasMigrateSetExactArgs(cmd, args)
		}
		if err := writeAtlasMigrateSetResult(cmd, tokens.withHistory(sourceVersions).withHistory(opaqueByVersion(opaque)), result); err != nil {
			return failAtlasCommand(cmd, err)
		}
		return nil
	}
	if err := atlasMigrateSetExactArgs(cmd, args); err != nil {
		return err
	}
	version, err := resolveAtlasMigrateSetVersion(tokens, opaque, args[0])
	if err != nil {
		return failAtlasCommand(cmd, err)
	}
	if r, ok := opaque.keys["R"]; ok && version >= r && len(repeatableFiles) > 0 {
		return failAtlasCommand(cmd, fmt.Errorf("cannot set version %q: it would record repeatable migrations %s as version R while %s is enabled",
			args[0], strings.Join(repeatableFiles, ", "), atlasRepeatableMigrationsEnvVar))
	}
	result, err := atlasmigrate.Set(cmd.Context(), conn, version, setOptions)
	if err != nil {
		return failAtlasCommand(cmd, remapAtlasExactIdentityError(err, sourceVersions))
	}
	if err := writeAtlasMigrateSetResult(cmd, tokens.withHistory(sourceVersions).withHistory(opaqueByVersion(opaque)), result); err != nil {
		return failAtlasCommand(cmd, err)
	}
	return nil
}

// atlasSetSource keeps one entry for version R in the verified snapshot so
// set can locate and remove an existing R row. The provider groups all R__
// files under that version and would reject a second file as a duplicate.
// Keep the full list for refusals and never write a row for the retained file.
func atlasSetSource(fsys fs.FS) (fs.FS, []string, error) {
	files, err := atlasRepeatableFiles(fsys)
	if err != nil || len(files) < 2 {
		return fsys, files, err
	}
	omit := make(map[string]bool, len(files)-1)
	for _, name := range files[1:] {
		omit[name] = true
	}
	source, err := fsnapshot.CaptureMatching(fsys, func(name string, _ fs.DirEntry) bool {
		return !omit[name]
	})
	return source, files, err
}

func atlasMigrateSetRevisionVersionComparator(
	format atlasmigrateimport.Format,
) migrator.AtlasRevisionVersionComparator {
	if format != atlasmigrateimport.FormatFlyway {
		return nil
	}
	return atlasmigrateimport.CompareFlywayRevisionOrder
}

func prepareAtlasMigrateSet(
	cmd *cobra.Command,
	opts atlasMigrateSetOptions,
) (
	prepared atlasMigrateSetPreparation,
	returnErr error,
) {
	project, loaded, err := openAtlasProjectForCommand(cmd)
	if err != nil {
		return atlasMigrateSetPreparation{}, err
	}
	prepared.project = project
	defer closeAtlasProjectOnError(&prepared.project, &returnErr)
	projectCfg := project.Config
	if loaded {
		opts.url = dbcli.EffectiveString(
			cmd,
			"url",
			opts.url,
			projectCfg.StringValue(projectconfig.StringDatabaseURL),
		)
		opts.dir = dbcli.EffectiveString(
			cmd,
			"dir",
			opts.dir,
			projectCfg.StringValue(projectconfig.StringMigrationDir),
		)
		opts.dirFormat = dbcli.EffectiveString(
			cmd,
			"dir-format",
			opts.dirFormat,
			projectCfg.StringValue(projectconfig.StringMigrationFormat),
		)
		opts.atlasEnv = dbcli.EffectiveString(
			cmd,
			dbcli.EnvFlagName,
			opts.atlasEnv,
			projectCfg.StringValue(projectconfig.StringEnvName),
		)
		opts.revisionsSchema = dbcli.EffectiveString(
			cmd,
			"revisions-schema",
			opts.revisionsSchema,
			projectCfg.StringValue(projectconfig.StringMigrationRevisionsSchema),
		)
	}
	dirFromProject, err := migrationDirFromProject(cmd, loaded, projectCfg, opts.dir)
	if err != nil {
		return prepared, err
	}
	if opts.dir == "" {
		return prepared, fmt.Errorf("migrations directory is required")
	}
	// The flag value is checked before --dir is parsed, where it was checked
	// when only the Atlas layout was accepted, so an invocation carrying two bad
	// values keeps printing the same one of them. The query spelling lives in
	// --dir and joins the resolution below.
	if _, err := resolveAtlasVerbDirFormat(cmd.ErrOrStderr(), "set", opts.dirFormat, nil); err != nil {
		return prepared, err
	}

	var localDir atlasargs.LocalDir
	if dirFromProject {
		localDir, err = prepared.project.resolveProjectMigrationDir(opts.dir)
	} else {
		localDir, err = prepared.project.resolveMigrationDirFlag(cmd.Context(), opts.dir)
	}
	if err != nil {
		return prepared, fmt.Errorf("atlas migrate set --dir: %w", err)
	}
	format, err := resolveAtlasVerbDirFormat(cmd.ErrOrStderr(), "set", opts.dirFormat, localDir.Query)
	if err != nil {
		return prepared, err
	}
	// Preserve Atlas-compatible directory diagnostics; the subsequent
	// CaptureLocal call remains the authoritative rooted read and rejects any
	// path changed after this check.
	info, err := prepared.project.statLocalDir(localDir)
	if err != nil {
		return prepared, fmt.Errorf("sql/migrate: %w", err)
	}
	if !info.IsDir() {
		return prepared, fmt.Errorf("sql/migrate: %q is not a dir", localDir.Path)
	}
	prepared.options = opts
	prepared.dir = localDir
	prepared.format = format
	return prepared, nil
}

// resolveAtlasMigrateSetVersion matches the source spelling exactly. Even
// numeric prefixes may carry significant zeros. Only Flyway uses a separate
// translation from the original name to the converted order key.
func resolveAtlasMigrateSetVersion(tokens flywayVersionTokens, opaque atlasIdentities, value string) (int64, error) {
	version, ok := opaque.keys[value]
	if tokens.translates() {
		version, ok = tokens.resolve(value)
	}
	if !ok {
		return 0, fmt.Errorf("migration with version %q not found", value)
	}
	return version, nil
}

type atlasIdentities struct {
	// keys maps exact source versions, including any leading zeros, to order keys.
	keys map[string]int64
	// positions reports that every order key is a position in execution
	// order ([migrationfile.AtlasKeyedByPosition]), so a number names no key.
	positions bool
}

// atlasOpaqueVersions reads exact file versions from the directory in
// execution order. Flyway keeps the original names in [flywayVersionTokens].
func atlasOpaqueVersions(fsys fs.FS, format atlasmigrateimport.Format) (atlasIdentities, error) {
	if format == atlasmigrateimport.FormatFlyway {
		return atlasIdentities{}, nil
	}
	files, err := migrationfile.Discover(fsys, migrationfile.DirFormatAtlas)
	if err != nil {
		return atlasIdentities{}, err
	}
	identities := atlasIdentities{keys: make(map[string]int64), positions: migrationfile.AtlasKeyedByPosition(files)}
	for _, file := range files {
		identities.keys[file.RevisionVersion()] = file.OrderKey
	}
	return identities, nil
}

// opaqueByVersion inverts [atlasOpaqueVersions] for rendering.
func opaqueByVersion(opaque atlasIdentities) map[int64]string {
	versions := make(map[int64]string, len(opaque.keys))
	for token, version := range opaque.keys {
		versions[version] = token
	}
	return versions
}

// writeAtlasMigrateSetResult reports source versions, including Flyway
// tokens, leading zeros and the opaque labels of Atlas files.
func writeAtlasMigrateSetResult(
	cmd *cobra.Command,
	tokens flywayVersionTokens,
	result migrator.AtlasRevisionSetResult,
) error {
	if len(result.Set) == 0 && len(result.Removed) == 0 {
		return nil
	}
	changes := make([]string, 0, 2)
	if len(result.Set) > 0 {
		changes = append(changes, fmt.Sprintf("%d set", len(result.Set)))
	}
	if len(result.Removed) > 0 {
		changes = append(changes, fmt.Sprintf("%d removed", len(result.Removed)))
	}

	out := cmd.OutOrStdout()
	summary := fmt.Sprintf("Current version is %s (%s)", atlasreport.RevisionIdentityLabel(tokens.render(result.CurrentVersion)), strings.Join(changes, ", "))
	if result.CurrentVersion == 0 {
		summary = fmt.Sprintf("All revisions deleted (%d in total)", len(result.Removed))
	}
	if _, err := fmt.Fprintf(out, "%s:\n\n", summary); err != nil {
		return fmt.Errorf("write migrate set summary: %w", err)
	}
	for _, revision := range result.Set {
		if err := writeAtlasMigrateSetRevision(out, tokens, "+", revision); err != nil {
			return err
		}
	}
	for _, revision := range result.Removed {
		if err := writeAtlasMigrateSetRevision(out, tokens, "-", revision); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintln(out); err != nil {
		return fmt.Errorf("write migrate set terminator: %w", err)
	}
	return nil
}

func writeAtlasMigrateSetRevision(
	out io.Writer,
	tokens flywayVersionTokens,
	action string,
	revision migrator.AtlasRevisionChange,
) error {
	version := revision.RevisionVersion
	if version == "" {
		version = tokens.render(revision.Version)
	}
	version = atlasreport.RevisionIdentityLabel(version)
	if revision.Description == "" {
		if _, err := fmt.Fprintf(out, "  %s %s\n", action, version); err != nil {
			return fmt.Errorf("write migrate set revision: %w", err)
		}
		return nil
	}
	if _, err := fmt.Fprintf(out, "  %s %s (%s)\n", action, version, revision.Description); err != nil {
		return fmt.Errorf("write migrate set revision: %w", err)
	}
	return nil
}

// Atlas sorts exact file versions as text. Converted Flyway migrations
// carry their own order keys, with source spellings kept only for display.
func lastAtlasSetVersion(opaque atlasIdentities, versions map[int64]string) int64 {
	var last string
	for version := range opaque.keys {
		last = max(last, version)
	}
	if last != "" {
		return opaque.keys[last]
	}
	var key int64
	for version := range versions {
		key = max(key, version)
	}
	return key
}
