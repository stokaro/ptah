package atlas

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasargs"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasmigrate"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/devsnapshot"
	"ptah.run/internal/cli/internal/editor"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/migrationwrite"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/readscope"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/urlname"
	"ptah.run/migration/generator"
)

type atlasMigrateDiffOptions struct {
	toURLs []string
	devURL string
	// devURLGiven records whether the operator supplied a dev database URL by
	// either spelling, which is a different question from whether devURL is
	// empty. The pinned community binary refuses an absent `--dev-url` with
	// cobra's required-flag wording and answers an explicitly empty one with the
	// client layer's missing-driver verdict, so the two rows need both facts.
	// See [requireAtlasDevURL].
	devURLGiven bool
	dirURL      string
	dirFormat   string
	format      string
	schemas     []string
	exclude     []string
	include     []string
	// includeSource names where include was written, for the refusal of one of
	// its selectors and of a selection that selects nothing.
	includeSource string
	lockTimeout   time.Duration
	dryRun        bool
	qualifier     string
	edit          bool
	policy        atlascompatpolicy.Policy
}

type atlasMigrateDiffRunner func(
	context.Context,
	*dbschema.DatabaseConnection,
	atlasmigrate.DiffOptions,
) (migrationwrite.DiffResult, error)

func newAtlasMigrateDiffCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	return newAtlasMigrateDiffCommandWithPolicyAndRunner(
		policy,
		atlasmigrate.GenerateDiff,
	)
}

func newAtlasMigrateDiffCommandWithRunner(run atlasMigrateDiffRunner) *cobra.Command {
	return newAtlasMigrateDiffCommandWithPolicyAndRunner(atlascompatpolicy.Full(), run)
}

func newAtlasMigrateDiffCommandWithPolicyAndRunner(
	policy atlascompatpolicy.Policy,
	run atlasMigrateDiffRunner,
) *cobra.Command {
	opts := atlasMigrateDiffOptions{policy: policy}
	cmd := &cobra.Command{
		Use:   "diff [flags] [name]",
		Short: "Compute migration diff against a desired schema",
		Long: `Atlas OSS ` + "`atlas migrate diff`" + ` command path.

Replays the local migration directory on the --dev-url database, compares the
resulting state to --to desired-state sources, and writes new Atlas-style
migration files plus atlas.sum when changes are found. The dev database must be
empty: the command refuses one that holds a table, and cleans it after the run.
--to accepts local .hcl, .yaml, .yml,
.sql, and .dbml schema files, one directly connectable database URL, one local Atlas
migration directory, or one env://<attribute> reference resolved through the
evaluated atlas.hcl env. A database used as --to must differ from --dev-url.
Use --schema to limit the comparison to selected schema names.
--qualifier prefixes every object in the generated statements with a custom
schema qualifier when working on a single schema. When the atlas.hcl env
enables diff.concurrent_index.create, new indexes are planned as CREATE INDEX
CONCURRENTLY; files carrying such statements are tagged with the Atlas
` + "`-- atlas:txmode none`" + ` directive, and plans mixing them with
transactional statements are split into a transactional file followed by a
concurrent-index file. On MySQL and MariaDB, a file migrate apply would refuse
to run inside a transaction, such as one that changes a trigger, is tagged with
the same directive. atlas.sum is updated only after every migration file
was written. With --edit the generated migration files open in $VISUAL or
$EDITOR before the directory checksum is finalized. A docker:// --dev-url
starts a throwaway PostgreSQL, MySQL or MariaDB container for the run and
removes it afterwards, from the engine's own image, or from the image a
docker+<driver>:// URL names; it needs a reachable container runtime, and it
is refused for any other engine.
When --env is set, the selected atlas.hcl env
can provide schema.src, dev, migration.dir, migration.lock_timeout,
exclude, schema.mode,
format.migrate.diff, and supported
diff policy values.` + atlasMigrateDiffExcludeHelp(policy) + atlasMigrateDiffIncludeHelp(policy),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := "migration"
			if len(args) == 1 {
				name = args[0]
			}
			return runAtlasMigrateDiff(cmd, opts, name, run)
		},
	}
	flags := cmd.Flags()
	flags.StringSliceVar(&opts.toURLs, "to", nil, "Desired schema target URL")
	flags.StringVar(&opts.devURL, "dev-url", "", "Dev database URL used to replay migrations and compute the diff")
	flags.StringVar(&opts.dirURL, "dir", "file://migrations", "Migration directory URL")
	flags.StringVar(&opts.dirFormat, "dir-format", "atlas", "Migration directory format")
	flags.StringVar(&opts.format, "format", "", "Atlas Go template output format")
	registerAtlasSchemaFlag(flags, &opts.schemas, "Schemas to diff", policy)
	registerAtlasLockTimeoutFlag(flags, &opts.lockTimeout, "Timeout for acquiring Atlas migration directory locks; zero or less tries them once")
	flags.StringVar(&opts.qualifier, "qualifier", "", "Qualify tables with a custom qualifier when working on a single schema")
	flags.BoolVar(&opts.edit, "edit", false, "Edit the generated migration files")
	flags.BoolVar(&opts.dryRun, "dry-run", false, "Print the generated migration file to stdout instead of writing it")
	if err := flags.MarkHidden("dry-run"); err != nil {
		panic(err)
	}
	// The arity validator is passed HERE, not declared in the literal above:
	// ConfigureCommandArgs assigns cmd.Args unconditionally, so a
	// `Args: cobra.MaximumNArgs(1)` field was overwritten with nil and this verb
	// silently accepted every extra positional. `migrate diff --to … one two`
	// exited 0 where the pinned community binary exits 1 with
	// `accepts at most 1 arg(s), received 2` (stokaro/ptah#1231 case 8); the
	// message below is cobra's own, which is where that binary's comes from too.
	cmdutil.ConfigureCommandArgs(cmd, cobra.MaximumNArgs(1))
	return cmd
}

//nolint:gocognit,gocyclo // Preserve precedence across config, URL and migration directory inputs.
func runAtlasMigrateDiff(
	cmd *cobra.Command,
	opts atlasMigrateDiffOptions,
	name string,
	run atlasMigrateDiffRunner,
) (runErr error) {
	// Resolved before the first early return: every diff replays its directory
	// on the dev database, and a malformed declaration must not wait for a run
	// that gets that far.
	devServerDisposable, err := devdocker.DisposableServerDeclared()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := dbcli.TrustReplaySQLDeclared(cmd); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	repeatables, err := resolveAtlasRepeatableReading()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.exclude, err = atlasMigrateDiffExcludeFromEnv(opts.policy)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.include, err = atlasMigrateDiffIncludeFromEnv(opts.policy)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.includeSource = atlasMigrateDiffIncludeEnvVar
	requests, err := resolveAtlasPlanningRequests()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := sqlitevirtual.ValidateExplicitURLToggle(opts.devURL); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	formatConfigured := cmd.Flags().Changed("format")
	// dirURLSpelled is --dir as the command line, its environment twin and the
	// flag default left it, captured before the atlas.hcl merge below can
	// replace it. The scheme requirement is read off that value rather than the
	// merged one: see [atlasDirSchemeIsAnswerable] for why a directory named by
	// atlas.hcl cannot answer the question at all.
	dirURLSpelled := opts.dirURL
	policy := atlasschema.DiffPolicy{}
	project, loaded, err := openAtlasProjectForCommand(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer closeAtlasProject(&project, &runErr)
	projectCfg := project.Config
	if loaded {
		configuredFormat, configuredPolicy, err := applyAtlasMigrateDiffProjectConfig(cmd, &opts, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		formatConfigured = formatConfigured || configuredFormat
		policy = configuredPolicy
	}
	policy = requests.applyTo(policy)
	// Captured after the atlas.hcl merge, because an env supplying `dev` counts
	// as having given the flag: the pinned binary runs such an invocation rather
	// than refusing it.
	opts.devURLGiven = atlasDevURLGiven(cmd, opts.devURL)
	// Resolve the comparison-owned toggle once the effective dev dialect is
	// known, before resolving the migration directory, desired source, or dev
	// database. Invalid non-SQLite URLs retain their measured diagnostics below.
	if dialect, dialectErr := atlasurl.DialectFromURL(opts.devURL); dialectErr == nil {
		if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	// This verb creates the directory it was pointed at, so it requires the
	// scheme the community binary requires: `migrate diff demo --dir mig2` exits
	// 1 there with `missing scheme for dir url. Did you mean "file://mig2"?` and
	// creates nothing, measured on the pinned v1.3.0 on 2026-08-06. The flag's
	// own default carries `file://`, so an omitted --dir passes.
	//
	// Hash, validate, status and lint apply the same requirement to their
	// command-line --dir. The project loader already stripped the scheme.
	if err := atlasargs.RequireDirScheme(dirURLSpelled); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The migration directory is resolved and gated before anything else this
	// verb validates. The position is measured against the pinned community
	// binary v1.3.0, not chosen: on an unhashed directory it prints the checksum
	// refusal ahead of `--to` being absent, ahead of an unreachable --dev-url,
	// ahead of a malformed --format template and ahead of `--dir-format goose`,
	// while an unknown flag and a second positional still win over it. Atlas
	// runs the gate in a pre-run hook, so everything cobra validates before
	// RunE precedes it and everything the command body validates follows it.
	localDir, err := resolveAtlasMigrateDiffDir(cmd, &project, opts.dirURL)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("atlas migrate diff --dir: %w", err))
	}
	// Both spellings that can name the directory's layout are resolved here,
	// once, with the `--dir` query outranking `--dir-format`. Unknown query keys
	// are ignored exactly as they are on the verbs that already accept them, and
	// a value neither spelling can parse is refused ahead of the atlas.sum gate,
	// which is where the community binary refuses it. See
	// [resolveWritingVerbDirFormat] for the measured table.
	dirFormat, err := resolveWritingVerbDirFormat(opts.dirFormat, localDir.Query)
	if err != nil {
		return cmdutil.Fail(cmd, atlasDirFormatError(
			"diff",
			atlasDirFormatSpelling(localDir.Query),
			err,
		))
	}
	// Positioned after the format refusal above and before the atlas.sum gate
	// below, which is where every verb that reads a `--dir` query reports it;
	// see [reportIgnoredDirQuery] for the two rules that fix the position.
	if err := reportIgnoredDirQuery(cmd.ErrOrStderr(), "diff", localDir.Query); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The gate runs over the SELECTED layout's covered set. On a foreign layout
	// that is not the Atlas set — golang-migrate's atlas.sum covers the
	// `.up.sql` halves alone — so verifying the Atlas one here would refuse a
	// directory the community binary, and this binary's own `migrate hash`,
	// both call clean.
	writeDir := project.writeLocalDir(localDir)
	migrationsDir, err := recoverMigrateDiffDirectory(cmd, project, localDir, writeDir, opts)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := verifyAtlasWriteDirChecksum(cmd, project, localDir, dirFormat); err != nil {
		return err
	}
	if err := validateAtlasMigrateDiffCurrentSource(project, localDir, dirFormat, opts.policy, opts.devURL); err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("validate current migration directory: %w", err))
	}
	if err := noteAtlasMigrateDiffRepeatables(cmd, project, localDir, repeatables.reads(dirFormat)); err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("atlas migrate diff --dir: %w", err))
	}
	if err := project.refuseWriteToReadOnlyMigrationDir(localDir, "atlas migrate diff"); err != nil {
		return err
	}

	projectEnv := atlassource.ProjectEnv{}
	if loaded {
		projectEnv, err = atlasSourceProjectEnv(cmd, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	if loaded && !cmd.Flags().Changed("to") &&
		(len(projectCfg.SchemaSources) > 0 || atlasExternalSchemaConfigured(projectCfg)) {
		opts.toURLs = []string{"env://src"}
	}
	desired, err := prepareAtlasMigrateDiffSource(contextOrBackground(cmd), opts, dirFormat, projectEnv)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	migrationSourceValidator := opts.policy.MigrationSourceValidator(opts.devURL)
	if err := desired.ValidateLocalSchemaSources(opts.policy.ValidateLocalSchemaSource); err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("load --to schema: %w", err))
	}
	desired, err = desired.PrepareMigrationSource(migrationSourceValidator)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("load --to schema: %w", err))
	}
	qualifier, err := migrationwrite.ParseQualifier(opts.qualifier)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if formatConfigured && strings.TrimSpace(opts.format) == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--format must not be empty"))
	}
	jsonPreview := opts.dryRun && !opts.policy.IsStrictCE() && migrateDiffJSONFormat(opts.format)
	if jsonPreview {
		opts.format = ""
	}
	format := atlasreport.NormalizeMigrateDiffFormat(opts.format)
	if err := atlasreport.ValidateMigrateDiffTemplate(format); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	lockTimeout := atlasLockWait(opts.lockTimeout)

	// The dev database is provisioned here, after every refusal this verb can
	// answer from its flags and its directory. The release is deferred before
	// the connection is opened so it runs after the connection is closed.
	devURL, releaseDev, err := devdocker.Resolve(cmd.Context(), opts.devURL, devdocker.Options{
		DeclaredDisposable: devServerDisposable,
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer releaseDev()

	// The provisioning wait has its own budget, so the connect timeout below
	// starts once a server is already listening.
	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), dbcli.DefaultConnectTimeout)
	defer cancel()
	conn, err := dbschema.ConnectToServer(connectCtx, devURL)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("connect to --dev-url: %w", err))
	}
	defer dbschema.CloseAndWarn(conn)
	if err := devsnapshot.RefuseConnection(cmd.Context(), conn, devsnapshot.Snapshot); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	var preparePublication func([]string) error
	if opts.edit {
		preparePublication = func(stagedPaths []string) error {
			return editor.Open(cmd.Context(), "", stagedPaths...)
		}
	}
	schemaVars, err := atlasVarFlagValues(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	runtime, err := atlasRuntime(cmd.Context(), opts.toURLs, opts.devURL)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The command has no --exclude, and reads the list of the selected env.
	diffResult, err := run(readscope.LeaveOutWithSetting(cmd.Context(), "the env of atlas.hcl"), conn, atlasmigrate.DiffOptions{
		AtlasEnv:     projectCfg.EnvName,
		Runtime:      runtime,
		Dir:          migrationsDir,
		ReplaySource: project.replaySource(localDir),
		// The same handle the preflight gate captured through. Handing it to the
		// writer is what keeps the publication bound to the project root the
		// directory was validated inside: without it the writer would carry only
		// migrationsDir and reopen it by pathname for locking, staging,
		// publication, the atlas.sum commit and recovery, so a directory or
		// ancestor replaced after resolution could take the write somewhere the
		// gate never looked (stokaro/ptah#1118).
		Root:                 migrateDiffWriterRoot(project, writeDir),
		Desired:              desired,
		SourceConnectTimeout: dbcli.DefaultConnectTimeout,
		Name:                 name,
		Format:               format,
		// The layout both spellings resolved to, carried through as one value.
		// The writer converts the existing directory through it, names and
		// composes the new files in it, and hashes its covered set.
		DirFormat: dirFormat,
		// The shared bidirectional planner is injected rather than imported by
		// internal/atlasmigrate: migration/generator already imports that package
		// for its directory and qualifier primitives. The adapter below preserves
		// that dependency direction while making every layout that publishes a
		// rollback share native reverse refinements and exact concurrent-index
		// identity. The native Atlas layout omits this hook because it publishes
		// no rollback half; its valid forward plan must not be refused for a
		// capability an unpublished reverse would require.
		PlanBidirectional:         compatBidirectionalPlannerForFormat(dirFormat, runtime),
		Schemas:                   opts.schemas,
		Exclude:                   opts.exclude,
		Include:                   opts.include,
		IncludeSource:             opts.includeSource,
		LockTimeout:               lockTimeout,
		Policy:                    policy,
		Qualifier:                 qualifier,
		DryRun:                    opts.dryRun,
		PreviewFiles:              jsonPreview,
		Diagnostics:               cmd.ErrOrStderr(),
		Vars:                      schemaVars,
		IgnoreUnknownHCLNames:     opts.policy.IgnoreUnknownHCLNames(),
		SQLTypeNames:              sqlschema.EngineTypeNames,
		UnrequestedSchemas:        atlasUnrequestedSchemas(opts.policy),
		OmitNullBackfill:          !opts.policy.FillsNullRowsWithDefault(),
		MarkFileModeRefusals:      !opts.policy.IsStrictCE(),
		WriteRoundingChecks:       !opts.policy.IsStrictCE(),
		ValidateDesiredSchema:     opts.policy.ValidateDesiredSchema,
		ValidateInspectedSchema:   opts.policy.ValidateInspectedSchema,
		ValidateLiveObject:        atlasLiveSchemaObjectValidator(opts.policy),
		ValidateMigrationSource:   migrationSourceValidator,
		ValidateLocalSchemaSource: opts.policy.ValidateLocalSchemaSource,
		PreparePublication:        preparePublication,
		// The same predicate the preflight above already applied, re-applied to
		// the locked snapshot. Passing it in is what keeps this verb from
		// carrying a second definition of a verified directory: without it the
		// library's own recheck accepts a missing atlas.sum, so a directory that
		// lost its sum between the preflight and the lock would be written to
		// and re-hashed.
		VerifyDir: func(fsys fs.FS) error {
			return checkAtlasWriteDirChecksum(cmd, fsys, dirFormat)
		},
		// Checked here rather than on the way in, because that is where the
		// community binary decides it: a name it cannot turn into a file refuses
		// a diff that has changes and passes one that has none. See
		// [checkAtlasMigrationName] for the measured table.
		VerifyName: func(name string) error {
			return checkAtlasMigrationName("diff", name)
		},
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if jsonPreview {
		dir := localDir.Path
		if project.isVirtualMigrationDir(localDir) {
			dir = project.migrationDisplay
		}
		if err := writeMigrateDiffPreview(cmd, dir, diffResult.PreviewFiles); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		return nil
	}
	if message := nothingToWrite(diffResult); message != "" {
		fmt.Fprintln(cmd.OutOrStdout(), message)
		return nil
	}
	if opts.dryRun {
		fmt.Fprint(cmd.OutOrStdout(), diffResult.SQL)
		return nil
	}
	// Atlas's data.template_dir writer synchronizes the new file and atlas.sum
	// back to the source directory without printing their backing host paths.
	// Ordinary --dir output remains unchanged; exposing the project-local path
	// here would both diverge from the pinned binary and leak an implementation
	// detail hidden behind the mem:// migration URL.
	if project.isVirtualMigrationDir(localDir) {
		return nil
	}
	for _, migrationPath := range diffResult.MigrationPaths {
		fmt.Fprintf(cmd.OutOrStdout(), "Created migration file: %s\n", migrationPath)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Updated migration checksum: %s\n", diffResult.SumPath)
	return nil
}

func migrateDiffJSONFormat(value string) bool {
	value, open := strings.CutPrefix(strings.TrimSpace(value), "{{")
	value, closed := strings.CutSuffix(value, "}}")
	return open && closed && slices.Equal(strings.Fields(value), []string{"json", "."})
}

func writeMigrateDiffPreview(cmd *cobra.Command, dir string, artifacts []migrationwrite.PublicationArtifact) error {
	type file struct {
		Name    string
		Content string
	}
	files := make([]file, 0, len(artifacts))
	for _, artifact := range artifacts {
		files = append(files, file{Name: artifact.Name, Content: string(artifact.Contents)})
	}
	return json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
		Files []file
		Dir   string
	}{Files: files, Dir: dir})
}

// applyAtlasMigrateDiffProjectConfig fills the options a selected atlas.hcl env
// supplies, where the command line left them unset. It reports whether the env
// configured the output format, and returns the env's diff policy.
func applyAtlasMigrateDiffProjectConfig(
	cmd *cobra.Command,
	opts *atlasMigrateDiffOptions,
	projectCfg projectconfig.Config,
) (bool, atlasschema.DiffPolicy, error) {
	if err := applyProjectLockTimeout(cmd, projectCfg, &opts.lockTimeout); err != nil {
		return false, atlasschema.DiffPolicy{}, err
	}
	opts.devURL = dbcli.EffectiveString(
		cmd,
		"dev-url",
		opts.devURL,
		projectCfg.StringValue(projectconfig.StringDevURL),
	)
	opts.dirURL = dbcli.EffectiveString(
		cmd,
		"dir",
		opts.dirURL,
		projectCfg.StringValue(projectconfig.StringMigrationDir),
	)
	// migration.format names the layout as --dir-format does, and the flag
	// wins. Without it, a golang-migrate directory named by its env was
	// hashed as an Atlas one, and the checksum gate refused every
	// `.down.sql` as added; hash, validate and new already read it.
	opts.dirFormat = dbcli.EffectiveString(
		cmd,
		"dir-format",
		opts.dirFormat,
		projectCfg.StringValue(projectconfig.StringMigrationFormat),
	)
	schemas, err := effectiveAtlasSchemas(cmd, opts.schemas, projectCfg)
	if err != nil {
		return false, atlasschema.DiffPolicy{}, err
	}
	opts.schemas = schemas
	opts.exclude = atlasMigrateDiffExclude(opts.exclude, projectCfg)
	if len(opts.include) == 0 {
		if err := dbcli.CheckProjectInclude(projectCfg); err != nil {
			return false, atlasschema.DiffPolicy{}, err
		}
	}
	opts.include, opts.includeSource = atlasMigrateDiffInclude(opts.include, projectCfg)
	formatValue := projectCfg.StringValue(projectconfig.StringFormatMigrateDiff)
	opts.format = dbcli.EffectiveString(cmd, "format", opts.format, formatValue)
	return formatValue.Present, atlasschema.ProjectDiffPolicy(projectCfg), nil
}

// noteAtlasMigrateDiffRepeatables says, under reading, that the replay of the
// directory reads its R__ files as versions. A directory that does not exist
// yet holds none.
func noteAtlasMigrateDiffRepeatables(
	cmd *cobra.Command,
	project atlasProject,
	dir atlasargs.LocalDir,
	reading atlasRepeatableReading,
) error {
	if !reading.enabled {
		return nil
	}
	source, err := project.captureLocal(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return reading.noteReadAsVersions(cmd.ErrOrStderr(), "diff", atlasmigrateimport.FormatAtlas, source.FileSystem)
}

func validateAtlasMigrateDiffCurrentSource(
	project atlasProject,
	dir atlasargs.LocalDir,
	format atlasmigrateimport.Format,
	policy atlascompatpolicy.Policy,
	devURL string,
) error {
	if !policy.IsStrictCE() {
		return nil
	}
	source, err := project.captureLocal(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	fSys := source.FileSystem
	if !migrationwrite.ReadsNativeAtlasDir(format) {
		loaded, err := atlasmigrateimport.LoadFS(fSys, dir.Path, format)
		if err != nil {
			return fmt.Errorf("read migration directory as %s: %w", format, err)
		}
		fSys = loaded.FS()
	}
	return policy.ValidateMigrationSourceForURL(fSys, devURL)
}

func compatBidirectionalPlannerForFormat(
	format atlasmigrateimport.Format,
	runtime generator.Runtime,
) func(context.Context, atlasmigrate.BidirectionalPlanInput) (atlasmigrate.BidirectionalPlan, error) {
	if migrationwrite.ReadsNativeAtlasDir(format) {
		return nil
	}
	return func(ctx context.Context, input atlasmigrate.BidirectionalPlanInput) (atlasmigrate.BidirectionalPlan, error) {
		return planCompatBidirectionalSchemaDiff(ctx, runtime, input, format)
	}
}

func planCompatBidirectionalSchemaDiff(
	ctx context.Context,
	runtime generator.Runtime,
	input atlasmigrate.BidirectionalPlanInput,
	format atlasmigrateimport.Format,
) (atlasmigrate.BidirectionalPlan, error) {
	createMode := generator.ConcurrentIndexDisabled
	if input.ConcurrentIndexCreate && platform.IsPostgresFamily(input.Dialect) {
		createMode = generator.ConcurrentIndexAll
	}
	dropMode := generator.ConcurrentIndexDisabled
	if input.ConcurrentIndexDrop && platform.IsPostgresFamily(input.Dialect) {
		dropMode = generator.ConcurrentIndexAll
	}
	plan, err := generator.PlanBidirectionalSchemaDiff(ctx, generator.BidirectionalSchemaPlanOptions{
		Runtime:       runtime,
		Diff:          input.Diff,
		DesiredSchema: input.DesiredSchema,
		CurrentSchema: input.CurrentSchema,
		Dialect:       input.Dialect,
		Capabilities:  input.Capabilities,
		Policy: generator.BidirectionalPlanPolicy{
			Create:               createMode,
			Drop:                 dropMode,
			OmitNullBackfill:     input.OmitNullBackfill,
			AllowTableRebuild:    input.AllowTableRebuild,
			TableRebuildRequest:  input.TableRebuildRequest,
			RecreateMovedTables:  input.RecreateMovedTables,
			MovedTablesRequest:   input.MovedTablesRequest,
			SkipCheckScan:        input.SkipCheckScan,
			NotNullLockSafe:      input.NotNullLockSafe,
			MaterializedLockSafe: input.MaterializedLockSafe,
			Clauses:              input.Clauses,

			Statements: input.Statements,
			Shape:      input.Shape,
		},
	})
	if err != nil {
		return atlasmigrate.BidirectionalPlan{}, err
	}
	parts, err := generator.SplitMigrationPlan(ctx, runtime, plan, generator.SplitMigrationOptions{
		SingleStatementAutocommit: format == atlasmigrateimport.FormatGolangMigrate,
	})
	if err != nil {
		return atlasmigrate.BidirectionalPlan{}, err
	}
	renderInput := func(plan *generator.BidirectionalSchemaPlan) atlasmigrate.BidirectionalPlan {
		return atlasmigrate.BidirectionalPlan{
			ForwardNodes:                 plan.Forward.Nodes,
			ReverseNodes:                 plan.Reverse.Nodes,
			ReverseRequiresNoTransaction: plan.Reverse.RequiresNoTransaction,
		}
	}
	if len(parts) == 1 && parts[0].NameSuffix == "" {
		return renderInput(parts[0].Plan), nil
	}
	result := atlasmigrate.BidirectionalPlan{Parts: make([]atlasmigrate.BidirectionalPart, 0, len(parts))}
	for _, part := range parts {
		result.Parts = append(result.Parts, atlasmigrate.BidirectionalPart{
			NameSuffix: part.NameSuffix,
			Plan:       renderInput(part.Plan),
		})
	}
	return result, nil
}

// resolveAtlasMigrateDiffDir parses the --dir value into the directory this run
// writes into, confining it to the atlas.hcl project root when that is where
// the value came from.
//
// "Came from the project" is read off the project itself rather than passed in:
// an unloaded atlas.hcl leaves the zero value, whose root is nil and whose
// StringValue reports nothing present, so the two conditions below already
// answer it.
func resolveAtlasMigrateDiffDir(
	cmd *cobra.Command,
	project *atlasProject,
	dirURL string,
) (atlasargs.LocalDir, error) {
	if project.root != nil &&
		!cmd.Flags().Changed("dir") &&
		project.StringValue(projectconfig.StringMigrationDir).Present {
		dir, err := project.resolveProjectMigrationDir(dirURL)
		if err != nil {
			return atlasargs.LocalDir{}, err
		}
		return dir, nil
	}
	return project.resolveMigrationDirFlag(cmd.Context(), dirURL)
}

func resolveMigrateDiffDirectory(dir atlasargs.LocalDir) (string, error) {
	if dir.AllowedRoot != "" {
		return pathguard.ResolveWithinRoot(dir.Path, dir.AllowedRoot)
	}
	return pathguard.ResolveCLIPath(dir.Path)
}

// migrateDiffWriterRoot returns the opened root the writer must stay inside, or
// nil when the operator named the directory directly.
//
// It reads the same two conditions [atlasProject.localOptions] uses for the
// reading half, deliberately: "did this directory come from the project file"
// is one question, and answering it differently for the gate and for the writer
// is how the two end up bound to different filesystem objects.
func migrateDiffWriterRoot(
	project atlasProject,
	dir atlasargs.LocalDir,
) *pathguard.OpenedDirectory {
	return project.localOptions(dir).Root
}

// prepareAtlasMigrateDiffSource validates the desired-state flags and the
// resolved directory layout.
//
// dirFormat arrives already resolved from both spellings rather than being
// re-derived from opts.dirFormat here, so "which layout is this run writing"
// has one answer.
//
// A foreign layout is not refused at this position: this verb writes the five
// external layouts (stokaro/ptah#1013), so the value is carried into the writer
// instead. What that does NOT move is the position of the value's own
// validation — an unparsable `--dir-format ATLAS` is refused ahead of the
// atlas.sum gate by [resolveWritingVerbDirFormat], and a parsable foreign one
// reaches the gate first, which is where the community binary answers it:
// measured on the
// pinned v1.3.0, an unhashed directory with `--dir-format goose` prints the
// checksum error, not a format complaint.
func prepareAtlasMigrateDiffSource(
	ctx context.Context,
	opts atlasMigrateDiffOptions,
	dirFormat atlasmigrateimport.Format,
	projectEnv atlassource.ProjectEnv,
) (atlassource.Set, error) {
	if len(opts.toURLs) == 0 {
		return atlassource.Set{}, fmt.Errorf("--to is required")
	}
	// The community wording, and the absent/empty split behind it, are owned by
	// [requireAtlasDevURL]: an absent flag is refused as a required flag, an
	// explicitly empty one is opened and answered `sql/sqlclient: missing
	// driver`, and a scheme naming no driver is named. Measured on the pinned
	// binary v1.3.0 on 2026-08-13.
	devURL := atlasDevURLInput{value: opts.devURL, given: opts.devURLGiven}
	if err := devURL.refuse(ctx); err != nil {
		return atlassource.Set{}, err
	}
	if opts.edit && !migrationwrite.ReadsNativeAtlasDir(dirFormat) {
		// `migrate new` draws the same line, for the same reason: the editor
		// opens the staged files and the operator's edits are then hashed, and
		// on a layout whose rollback half is a second file or a directive
		// section that promise is one this surface has not measured.
		return atlassource.Set{}, fmt.Errorf(
			"atlas migrate diff --edit: --edit applies only to an atlas directory, but this directory is read as %s",
			dirFormat,
		)
	}
	if opts.edit && opts.dryRun {
		return atlassource.Set{}, fmt.Errorf("atlas migrate diff --edit cannot be combined with --dry-run: dry runs write no migration file to edit")
	}
	// A `docker://` value is not refused here. It names its own dialect,
	// so every check below -- and the isolation check in particular, which asks
	// whether the dev database and `--to` are the same database -- answers the
	// same way for it as for the URL it will be provisioned into. The container
	// itself is started later, next to the connection that uses it.
	toSet, err := atlassource.ClassifySet("--to", opts.toURLs, projectEnv, dbschema.NativeSources(ctx))
	if err != nil {
		return atlassource.Set{}, err
	}
	if err := toSet.EnsureDevDatabase(opts.devURL); err != nil {
		return atlassource.Set{}, err
	}
	if err := toSet.EnsureDevIsolation(ctx, opts.devURL); err != nil {
		return atlassource.Set{}, err
	}
	if _, _, err := atlassource.PinDialect(ctx, opts.devURL, urlname.Source{}, toSet); err != nil {
		return atlassource.Set{}, err
	}
	return toSet, nil
}

// nothingToWrite is what migrate diff says when it writes no file, and empty
// when it writes one. A difference the run left as it is, which a warning above
// has named, keeps the directory from being synced.
func nothingToWrite(result migrationwrite.DiffResult) string {
	switch {
	case result.Synced:
		return "The migration directory is synced with the desired state, no changes to be made"
	case result.NotPlanned > 0:
		return "No migration file written, but the migration directory is not synced with the desired state: see the warnings above"
	default:
		return ""
	}
}

func recoverMigrateDiffDirectory(cmd *cobra.Command, project atlasProject, localDir, writeDir atlasargs.LocalDir, opts atlasMigrateDiffOptions) (string, error) {
	migrationsDir, err := resolveMigrateDiffDirectory(writeDir)
	if err != nil {
		return "", fmt.Errorf("resolve migration directory: %w", err)
	}
	if !project.isVirtualMigrationDir(localDir) {
		if err := migrationwrite.RecoverBeforeChecksum(cmd.Context(), migrateDiffWriterRoot(project, writeDir), migrationsDir, atlasLockWait(opts.lockTimeout)); err != nil {
			return "", fmt.Errorf("recover migration directory: %w", err)
		}
	}
	return migrationsDir, nil
}
