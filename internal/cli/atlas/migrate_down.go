package atlas

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/config/projectconfig"
	"ptah.run/core/lintext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasargs"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasmigrate"
	"ptah.run/internal/atlasmigrateimport"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/cli/internal/cmdadapter"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/dirtyhint"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/cli/internal/migratelock"
	"ptah.run/internal/cli/internal/migrationsource"
	"ptah.run/internal/cli/internal/valuerounding"
	"ptah.run/internal/cli/migratedown"
	"ptah.run/internal/clisurface"
	"ptah.run/internal/devreach"
	"ptah.run/internal/envbool"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/urlname"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/shadow"
)

// newAtlasMigrateDownCommand wraps the table-driven `atlas migrate down`
// forward with a dedicated --format path. Without --format the original
// forward runs unchanged, so the default output and exit codes stay
// byte-identical to the plain forward; with --format (flag or PTAH_FORMAT) the
// verb executes the rollback through internal/atlasmigrate and renders the
// Atlas Go-template report instead of the native text output. A
// format.migrate.down template of the selected project is the default of
// --format; see [openAtlasDownTemplateProject]. Under
// PTAH_ATLAS_REPEATABLE_MIGRATIONS both paths refuse a directory that holds an
// R__ file where they read it, before they connect; see
// [atlasRepeatableReading.refuseDown].
func newAtlasMigrateDownCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	verb := atlasMigrateDownVerb()
	cmd := newAtlasAdapterCommand("migrate", verb)
	forward := cmd.RunE
	cmd.RunE = func(cmd *cobra.Command, args []string) (runErr error) {
		if cmdadapter.AnswersHelp(cmd, args) {
			return forward(cmd, args)
		}
		allowValueRounding, err := atlasValueRounding.Resolve()
		if err != nil {
			return err
		}
		cmd.SetContext(valuerounding.WithMigrationPolicy(cmd.Context(), migrator.ValueRounding{
			Allowed: allowValueRounding, Request: atlasValueRoundingEnvVar + "=1",
		}))
		repeatables, err := resolveAtlasRepeatableReading()
		if err != nil {
			return err
		}
		var template selectedAtlasProject
		wantsFormat := atlasMigrateDownWantsFormat(verb, args)
		if !wantsFormat {
			if template, err = openAtlasDownTemplateProject(cmd, verb, policy, args); err != nil {
				return err
			}
			// The report closes the project too, and closing it twice is safe.
			defer closeAtlasProject(&template.project, &runErr)
			wantsFormat = template.loaded
		}
		if !wantsFormat {
			// The forwarded rollback reads PTAH_MIGRATIONS_ENGINE through the
			// native --migrations-engine binding, whose refusal of an empty
			// value says to leave that flag out. This verb has no such flag,
			// so the value is refused here first, naming only the variable.
			if _, err := migrationsEngineFromEnv(); err != nil {
				return err
			}
			cmd.SetContext(repeatables.downSourceCheck(cmd.Context()))
			return forward(cmd, args)
		}
		return runAtlasMigrateDownFormat(cmd, verb, policy, repeatables, args, template)
	}
	return cmd
}

// openAtlasDownTemplateProject opens the project the invocation selects when it
// supplies the report template, and returns a project that is not loaded
// otherwise. The caller closes the project.
//
// The forwarded rollback loads the project itself, and loading one can run a
// program or mint a token. So the file is evaluated here only when it declares
// a template for this verb.
//
// The template is a default, so it does not stop a run that the report cannot
// carry out: that run is forwarded, with a note that the template is not used.
// See [atlasDownTemplateObstacle].
func openAtlasDownTemplateProject(
	cmd *cobra.Command,
	verb atlasVerb,
	policy atlascompatpolicy.Policy,
	args []string,
) (selectedAtlasProject, error) {
	project, remaining, err := resolveAtlasProjectArgs(cmd, args)
	if err != nil {
		return selectedAtlasProject{}, err
	}
	declared, err := atlasProjectDeclaresDownTemplate(project.flags)
	if err != nil || !declared {
		return selectedAtlasProject{}, err
	}
	selected, err := openMergedProjectConfigWithPolicy(cmd.Context(), project.flags, policy, "migrate down")
	if err != nil {
		return selectedAtlasProject{}, err
	}
	if !selected.targetConfig.StringValue(projectconfig.StringFormatMigrateDown).Present {
		return selectedAtlasProject{}, selected.project.Close()
	}
	obstacle := atlasDownTemplateObstacle(verb, remaining, selected.targetConfig)
	if obstacle == "" {
		return selected, nil
	}
	fmt.Fprintf(cmd.ErrOrStderr(), "note: atlas.hcl format.migrate.down is not used: %s\n", obstacle)
	return selectedAtlasProject{}, selected.project.Close()
}

// atlasDownTemplateObstacle says why a run with args cannot render the report,
// and is empty when it can. The report takes none of the native flags the
// forwarded rollback passes on, and reads the Atlas directory format only.
func atlasDownTemplateObstacle(verb atlasVerb, args []string, cfg projectconfig.Config) string {
	opts, err := parseAtlasMigrateDownFormatArgs(verb, args)
	if err != nil {
		return err.Error()
	}
	if opts.plan {
		return "a derived rollback has no migration files for the report to name"
	}
	if _, err := atlasMigrateDirFormatValue(cfg.StringValue(projectconfig.StringMigrationFormat).Value); err != nil {
		return fmt.Sprintf("migration.format: %v", err)
	}
	return ""
}

// atlasProjectDeclaresDownTemplate reports whether any format.migrate block of
// the project file sets `down`. A file that does not parse declares none here:
// the run that reads it reports why.
func atlasProjectDeclaresDownTemplate(flags atlasProjectFlagValues) (bool, error) {
	source, loaded, err := openAtlasProjectSource(flags)
	if err != nil || !loaded {
		return false, err
	}
	file, diags := hclsyntax.ParseConfig(source.raw, source.path, hcl.InitialPos)
	if err := source.Close(); err != nil || diags.HasErrors() {
		return false, err
	}
	body, ok := file.Body.(*hclsyntax.Body)
	return ok && declaresDownTemplate(body), nil
}

func declaresDownTemplate(body *hclsyntax.Body) bool {
	return slices.ContainsFunc(body.Blocks, func(block *hclsyntax.Block) bool {
		if block.Type != "format" {
			return declaresDownTemplate(block.Body)
		}
		return slices.ContainsFunc(block.Body.Blocks, func(nested *hclsyntax.Block) bool {
			return nested.Type == "migrate" && nested.Body.Attributes["down"] != nil
		})
	})
}

// atlasMigrateDownWantsFormat reports whether the invocation requests Atlas
// Go-template output: an explicit --format flag, or the PTAH_FORMAT
// environment value the arg mapper would otherwise inject.
func atlasMigrateDownWantsFormat(verb atlasVerb, args []string) bool {
	if atlasargs.FlagPresent(verb.flags, args, "format") {
		return true
	}
	return os.Getenv("PTAH_FORMAT") != ""
}

type atlasMigrateDownFormatOptions struct {
	url             string
	dir             string
	devURL          string
	toVersion       string
	format          string
	revisionsSchema string
	lockTimeout     string
	dryRun          bool
	// toTag, skipChecks and plan are the three flags stokaro/ptah#1621
	// implemented. They live on the options struct rather than as parser
	// locals because this path builds its own execution: a value parsed into a
	// local here is silently dropped, which is what made --to-tag roll the
	// whole history back instead of stopping at the tag.
	toTag      string
	skipChecks bool
	plan       bool
	// amount is the amount argument, 0 when none was given.
	amount uint64
	// migrationsEngine is PTAH_MIGRATIONS_ENGINE, which the run resolves
	// before anything else; see [migrationsEngineFromEnv].
	migrationsEngine string

	flagSet *pflag.FlagSet
	config  projectconfig.Config
	// rawDir preserves the pre-resolution --dir value for the report's Env.Dir.
	rawDir string
	// dirOptions preserve the live atlas.hcl root for contained project paths.
	dirOptions migrationsource.LocalOptions
}

//nolint:gocognit,gocyclo // The rollback report must reflect the last completed revision on each exit.
func runAtlasMigrateDownFormat(
	cmd *cobra.Command,
	verb atlasVerb,
	compatibilityPolicy atlascompatpolicy.Policy,
	repeatables atlasRepeatableReading,
	args []string,
	opened selectedAtlasProject,
) (runErr error) {
	migrationsEngine, err := migrationsEngineFromEnv()
	if err != nil {
		return err
	}
	integrityPolicy, err := migrationintegrity.Resolve()
	if err != nil {
		return err
	}
	runner, err := atlasDownRunnerFromEnv()
	if err != nil {
		return err
	}
	// The forwarded rollback reads PTAH_SERVER_DETAILS through the native
	// --server-details binding. This path builds its own migrator, so it reads
	// the variable itself, for the reason it reads PTAH_RUNNER: an output flag
	// must not drop what the run was asked to show.
	serverDetails, err := resolveAtlasApplyServerDetails(cmd)
	if err != nil {
		return err
	}
	// The forwarded rollback reads PTAH_TRUST_REPLAY_SQL through the native
	// --trust-replay-sql binding. This path replays the rollback on the dev
	// database on its own, so it reads the variable for the dev replay guard.
	if err := dbcli.TrustReplaySQLDeclared(cmd); err != nil {
		return err
	}
	// A golang-migrate file runs the way golang-migrate runs it, which opens no
	// transaction around a file, on the target and on the dev database alike.
	ownTransactions := runner.TransactionOwner() == lintext.TransactionOwnerFile
	project, remaining, err := resolveAtlasProjectArgs(cmd, args)
	if err != nil {
		return err
	}

	opts, err := parseAtlasMigrateDownFormatArgs(verb, remaining)
	if err != nil {
		return err
	}
	opts.migrationsEngine = migrationsEngine
	if !opened.loaded {
		// Same rule as resolveAtlasVerbProject: only -c and --env name a project
		// file; --var supplies values to one and opens none.
		opened, err = openMergedProjectConfigWithPolicy(cmd.Context(), project.flags, compatibilityPolicy, "migrate down")
		if err != nil {
			return err
		}
	}
	loadedProject, err := applyAtlasMigrateDownFormatProjectConfig(cmd.Context(), cmd.ErrOrStderr(), opts, opened)
	if err != nil {
		return err
	}
	defer closeAtlasProject(&loadedProject, &runErr)
	safety, err := migratedown.ResolveRollbackSafety(cmd.Context(), atlasNativeEnvPrefix, opts.config, opts.dryRun)
	if err != nil {
		return err
	}
	if strings.TrimSpace(opts.format) == "" {
		return fmt.Errorf("--format must not be empty")
	}
	if err := atlasreport.ValidateMigrateDownTemplate(opts.format); err != nil {
		return err
	}
	if opts.url == "" {
		return fmt.Errorf("database URL is required")
	}
	if opts.dir == "" {
		return fmt.Errorf("migrations directory is required")
	}
	limit, err := atlasmigrate.DownStop{
		Amount: opts.amount,
		// The environment fallback marks the flag changed when its variable
		// gives a value, and reads an empty variable as absent.
		ToVersion:      opts.toVersion,
		ToVersionGiven: opts.flagSet.Changed("to-version"),
		ToTag:          opts.toTag,
		ToTagGiven:     opts.flagSet.Changed("to-tag"),
	}.Limit()
	if err != nil {
		return err
	}
	targetVersion, err := parseAtlasMigrateDownTarget(opts.toVersion)
	if err != nil {
		return err
	}
	migrationLockTimeout, err := migrateflags.ParseMigrationLockTimeout(opts.lockTimeout)
	if err != nil {
		return err
	}
	var source migrationsource.LocalSource
	if loadedProject.isVirtualMigrationDir(loadedProject.migrationDir) {
		source, err = loadedProject.captureLocal(loadedProject.migrationDir)
	} else {
		source, err = migrationsource.CaptureLocal(opts.dir, opts.dirOptions)
	}
	if err != nil {
		return fmt.Errorf("atlas migrate down --dir: %w", err)
	}
	if err := repeatables.refuseDown(source.FileSystem); err != nil {
		return err
	}
	dir := source.Display

	// `migrate down` joins the atlas.sum gate family here, on the same
	// verb-neutral predicate `migrate apply`, `migrate status` and
	// `migrate set` run, and in the same position: after the directory
	// snapshot, before the database connection.
	//
	// It was the one verb that read a NATIVE Atlas directory, executed SQL from
	// it, and sat outside the stokaro/ptah#974 gate. That was never a parity
	// decision — the pinned community binary answers
	// `'atlas migrate down' is not supported by the community version`, so
	// there is no oracle behavior to match and compatibility policy (b) applies:
	// matching is the floor, not the ceiling. Refusing here cannot break policy
	// (a) either, which forbids exiting 0 where the community binary exits 1.
	if compatibilityPolicy.IsStrictCE() {
		if err := verifyAtlasApplyChecksum(cmd, source.FileSystem, atlasmigrateimport.FormatAtlas); err != nil {
			return err
		}
	} else if _, err := migrationintegrity.GateWithPolicy(
		cmd.Context(),
		cmd.ErrOrStderr(),
		source.FileSystem,
		migrationfile.DirFormatAtlas,
		integrityPolicy,
		migrationintegrity.Options{},
	); err != nil {
		return err
	}

	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), dbcli.DefaultConnectTimeout)
	defer cancel()
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.url)
	if err != nil {
		return fmt.Errorf("error connecting to database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)

	// --plan derives the rollback from a schema difference, which produces
	// generated statements rather than the per-migration reverts this report is
	// shaped around: its Planned and Reverted arrays name migration files, and
	// a derived plan has none. Refusing the combination names it; accepting it
	// would emit a report whose file lists silently disagree with what ran
	// (stokaro/ptah#1621).
	if opts.plan {
		return fmt.Errorf(
			"--plan and --format cannot be combined: a derived rollback has no migration files for the report to name")
	}

	// The tag resolves here, against the same revision metadata the forwarding
	// path uses. Parsing it and not resolving it left the target at its default
	// of 0, so a bounded rollback reverted the entire history instead
	// (stokaro/ptah#1621).
	if strings.TrimSpace(opts.toTag) != "" {
		targetVersion, err = resolveAtlasDownFormatTag(cmd.Context(), conn, opts, source.FileSystem)
		if err != nil {
			return err
		}
	}

	plan, err := atlasmigrate.PrepareDown(cmd.Context(), conn, atlasmigrate.DownOptions{
		Timeouts:         safety.Timeouts,
		Preflight:        safety.Hook(opts.url, conn.Info().Dialect, cmd.ErrOrStderr()),
		AtlasEnv:         opts.config.EnvName,
		MigrationsEngine: opts.migrationsEngine,
		Dir:              dir,
		FS:               source.FileSystem,
		TargetVersion:    targetVersion,
		Limit:            limit,
		DryRun:           opts.dryRun,
		// The schema as given: the migrator places Atlas's table where Atlas
		// keeps it, as the forwarded rollback does, and refuses a history it
		// would read past.
		RevisionsSchema:      opts.revisionsSchema,
		MigrationLockTimeout: migrationLockTimeout,
		SkipChecks:           opts.skipChecks,
		ValueRounding:        valuerounding.MigrationPolicy(cmd.Context(), false),
		OwnTransactions:      ownTransactions,
	})
	if err != nil {
		return migratedown.WithDerivedRollbackHint(err, atlasDerivedRollbackFlags)
	}
	// A run that counts back stops at the version the plan read from the
	// history, which the dev replay and the report name.
	targetVersion = plan.TargetVersion

	// A rollback with nothing to replay still opens the dev database it was
	// given, so a --dev-url nothing answers on fails here and not on the next
	// rollback that has something to verify; see [devreach]. A docker:// URL
	// is parsed and no container is started.
	if plan.Noop() {
		if _, err := devreach.Server(cmd.Context(), conn.Info().Dialect, urlname.Names{}, opts.devURL, dbcli.DefaultConnectTimeout); err != nil {
			return err
		}
	}
	// Replay the rollback plan on the dev database first, so a failing or
	// missing down migration aborts before the target is touched.
	if opts.devURL != "" && !plan.Noop() {
		// Inside the guard on purpose: a rollback with nothing to replay must
		// not pay for a container it will not use.
		devURL, releaseDev, resolveErr := dbcli.ResolveShadowDB(cmd.Context(), opts.devURL)
		if resolveErr != nil {
			return resolveErr
		}
		defer releaseDev()

		providerOptions := []migrator.FSProviderOption{
			migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas),
			migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: opts.config.EnvName}),
			migrator.WithAtlasVerbatimDescriptions(),
		}
		if ownTransactions {
			providerOptions = append(providerOptions, migrator.WithOwnTransactions())
		}
		err := shadow.VerifyRollback(cmd.Context(), shadow.RollbackVerifyOptions{
			TargetConnection:  conn,
			ShadowDatabaseURL: devURL,
			MigrationsFS:      source.FileSystem,
			CurrentVersion:    plan.CurrentVersion,
			TargetVersion:     targetVersion,
			ProviderOptions:   providerOptions,
			// The target run's own layout, which keeps a version that is not
			// a number.
			RevisionTableFormat: migrator.RevisionTableFormatAtlas,
			ConnectTimeout:      dbcli.DefaultConnectTimeout,
			SkipChecks:          opts.skipChecks,
			ValueRounding:       valuerounding.MigrationPolicy(cmd.Context(), false),
			Trust:               dbcli.ShadowReplayTrust(cmd.Context()),
			MigrationsEngine:    opts.migrationsEngine,
		})
		if err != nil {
			return migratedown.WithDerivedRollbackHint(err, atlasDerivedRollbackFlags)
		}
	}

	result, execErr := plan.Execute(cmd.Context())
	writeErr := atlasreport.WriteMigrateDownFormat(cmd.OutOrStdout(), opts.format, atlasreport.MigrateDownResultOptions{
		Driver:           conn.Info().Dialect,
		URL:              opts.url,
		Dir:              opts.rawDir,
		FS:               source.FileSystem,
		Migrations:       result.Migrations,
		PlannedVersions:  result.PlannedVersions,
		RevertedVersions: result.RevertedVersions,
		CurrentVersion:   result.CurrentVersion,
		TargetVersion:    targetVersion,
		Reverted:         result.Reverted,
		StartedAt:        result.StartedAt,
		EndedAt:          result.EndedAt,
		ErrorText:        result.ErrorText,
		DownError:        result.DownError,
	})
	if execErr != nil {
		execErr = migratedown.WithDerivedRollbackHint(execErr, atlasDerivedRollbackFlags)
		// PrepareDown reads the directory in the Atlas format and keeps the
		// Atlas revision table in the schema the run was given, as the
		// forwarded rollback is told to.
		execErr = withDirtyRevisionHint(cmd.Context(), execErr, plan, dirtyhint.Reading{
			Dir:            source.FileSystem,
			DirFormat:      migrationfile.DirFormatAtlas,
			RevisionFormat: migrator.RevisionTableFormatAtlas,
			Schema:         opts.revisionsSchema,
		})
		// The template has no field for the server details, so they go to
		// stderr beside it, as on `migrate apply --format`.
		serverDetails.Options.Source = source.FileSystem
		if text := serverDetails.Text(execErr); text != "" {
			fmt.Fprintln(cmd.ErrOrStderr(), text)
		}
		if writeErr != nil {
			return fmt.Errorf("%w; additionally failed to write --format output: %v", execErr, writeErr)
		}
		return execErr
	}
	return writeErr
}

// atlasDerivedRollbackFlags is the run that derives a rollback, as this path
// has to name it: a report names migration files, and a derived rollback has
// none, so --plan and --format do not combine.
const atlasDerivedRollbackFlags = "run without --format and pass --plan with --dev-url"

// withDirtyRevisionHint adds to err, when it is the refusal to roll back past
// a dirty revision, the command that ends the revision: the hint the forwarded
// rollback prints for the same row. The template has no field for it, so it
// goes to stderr with the refusal. Any other error is returned as it is.
func withDirtyRevisionHint(
	ctx context.Context,
	err error,
	plan atlasmigrate.DownPlan,
	reading dirtyhint.Reading,
) error {
	dirty, ok := errors.AsType[*migrator.DirtyMigrationError](err)
	if !ok {
		return err
	}
	return fmt.Errorf("%w\n%s", err, dirtyhint.Recovery(dirtyhint.Revision{
		Revision:        &dirty.Revision,
		OwnTransactions: plan.RevisionBodyOpensOwnTransactions(dirty.Revision),
		FileStatements:  dirtyhint.FileStatements(plan, dirty.Revision),
		CommittedPart:   plan.RevisionMayHaveCommittedPart(dirty.Revision),
		Selection:       reading.Selection(),
		Surface:         clisurface.From(ctx),
	}))
}

// atlasDownRunnerFromEnv is the runner the formatted rollback reads from
// PTAH_RUNNER, the environment twin of the native --runner flag.
//
// Without --format, `migrate down` forwards to native `migrations down`, which
// reads the variable through its flag binding. With --format this command
// builds its own migrator, so it reads the variable itself: an output flag
// must not change what a rollback runs. The compatibility surface takes no
// --runner flag of its own. An absent or empty value is the ptah runner, and
// a value that names no runner is refused before the directory is read, with
// the refusal the forwarded rollback prints.
func atlasDownRunnerFromEnv() (migrateflags.Runner, error) {
	value, ok := os.LookupEnv(cmdflags.EnvName(atlasNativeEnvPrefix, migrateflags.RunnerFlag))
	if !ok {
		return migrateflags.RunnerPtah, nil
	}
	return migrateflags.ParseRunner(value)
}

// parseAtlasMigrateDownFormatArgs parses the Atlas down flag surface for the
// format path. The default output path forwards unrecognized flags to the
// native command; the format path executes directly, so an unrecognized flag
// fails loudly here instead of being silently dropped.
func parseAtlasMigrateDownFormatArgs(verb atlasVerb, args []string) (*atlasMigrateDownFormatOptions, error) {
	if err := rejectNativeOnlyAtlasFlags("migrate", verb, args); err != nil {
		return nil, err
	}
	opts := &atlasMigrateDownFormatOptions{}
	flagSet := pflag.NewFlagSet("atlas migrate down", pflag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	flagSet.StringVarP(&opts.url, "url", "u", "", "")
	flagSet.StringVar(&opts.dir, "dir", "", "")
	flagSet.StringVar(&opts.devURL, "dev-url", "", "")
	flagSet.StringVar(&opts.toVersion, "to-version", "", "")
	flagSet.StringVar(&opts.toTag, "to-tag", "", "")
	flagSet.BoolVar(&opts.dryRun, "dry-run", false, "")
	flagSet.StringVar(&opts.format, "format", "", "")
	flagSet.StringVar(&opts.revisionsSchema, "revisions-schema", "", "")
	flagSet.StringVar(&opts.lockTimeout, "lock-timeout", "", "")
	flagSet.BoolVar(&opts.skipChecks, "skip-checks", false, "")
	flagSet.BoolVar(&opts.plan, "plan", false, "")
	if err := flagSet.Parse(args); err != nil {
		return nil, fmt.Errorf("atlas migrate down: %w", err)
	}
	amount, err := atlasmigrate.ParseDownAmount(flagSet.Args())
	if err != nil {
		return nil, err
	}
	opts.amount = amount
	if err := applyAtlasMigrateDownEnvFallback(verb, flagSet); err != nil {
		return nil, err
	}
	for _, name := range atlasMigrateDownUnsupportedFlags {
		if !flagSet.Changed(name) {
			continue
		}
		flag, ok := atlasVerbFlag(verb, name)
		if !ok {
			return nil, fmt.Errorf("atlas migrate down does not accept --%s", name)
		}
		return nil, atlasargs.UnsupportedFlagError("migrate", "down", flag, "")
	}
	if opts.dir != "" {
		opts.rawDir = opts.dir
		dir, err := atlasargs.LocalDirValue(opts.dir)
		if err != nil {
			return nil, fmt.Errorf("atlas migrate down --dir: %w", err)
		}
		opts.dir = dir
	}
	opts.flagSet = flagSet
	return opts, nil
}

// atlasMigrateDownUnsupportedFlags are the Atlas down flags this command
// accepts for help parity but refuses at runtime.
//
// It is empty: stokaro/ptah#1621 implemented the last three. The slice stays
// because the refusal machinery around it is what a future waived flag would
// use, and an empty list is a clearer statement than a deleted one.
var atlasMigrateDownUnsupportedFlags []string

// atlasMigrateDownExplicitOnlyFlags are the flags this path must not fill from
// a PTAH_<FLAG> environment value.
//
// It is empty, and the reason the one entry left is worth recording. Until
// stokaro/ptah#1621, --skip-checks was excluded here because `migrate apply`
// reads PTAH_SKIP_CHECKS as its pre-migration check bypass while down had no
// checks to bypass -- so on this verb an ambient value was not an ask at all,
// and honoring it would have failed every `migrate down` in a shell where an
// apply had exported it.
//
// Both halves of that changed. stokaro/ptah#1715 taught `-- +ptah check` the
// down direction, so down bodies carry checks that abort a rollback, and
// --skip-checks now bypasses them. The variable therefore means the same thing
// on both verbs, and an exclusion premised on the meanings differing has
// nothing left to stand on.
//
// --format was always absent for a different reason: it is unsupported in the
// mapper but IS honored here, and atlasMigrateDownWantsFormat routes to this
// path on PTAH_FORMAT alone.
var atlasMigrateDownExplicitOnlyFlags []string

// applyAtlasMigrateDownEnvFallback fills unset flags from PTAH_<FLAG>
// environment values, mirroring the env convention the forward path's arg
// mapper applies.
func applyAtlasMigrateDownEnvFallback(verb atlasVerb, flagSet *pflag.FlagSet) error {
	var envErr error
	flagSet.VisitAll(func(flag *pflag.Flag) {
		if envErr != nil || flag.Changed {
			return
		}
		if slices.Contains(atlasMigrateDownExplicitOnlyFlags, flag.Name) {
			return
		}
		variable, bound := cmdflags.EnvBindingName(atlasNativeEnvPrefix, flag)
		if !bound {
			return
		}
		value, ok := os.LookupEnv(variable)
		if !ok {
			return
		}
		if flag.Value.Type() == "bool" {
			// One grammar and one error for every boolean PTAH_* variable, and an
			// explicitly empty one is a configuration error rather than a silent
			// "unset". See [ptah.run/internal/envbool] and
			// stokaro/ptah#1334.
			parsed, err := envbool.Parse(variable, value)
			if err != nil {
				envErr = fmt.Errorf("atlas migrate down: %w", err)
				return
			}
			if !parsed {
				return
			}
		} else if err := atlasVerbEmptyEnvCheck(verb, flag.Name, value); err != nil {
			// The rule the forwarded path's flag declares, so an empty
			// PTAH_REVISIONS_SCHEMA is refused on both paths.
			envErr = err
			return
		} else if value == "" {
			return
		}
		if err := flag.Value.Set(value); err != nil {
			envErr = fmt.Errorf("atlas migrate down: invalid value %q for %s: %w", value, variable, err)
			return
		}
		flag.Changed = true
	})
	return envErr
}

// atlasVerbEmptyEnvCheck applies the [atlasargs.Flag.EmptyEnv] rule verb
// declares on the flag name to value, the value of its PTAH_* variable.
func atlasVerbEmptyEnvCheck(verb atlasVerb, name, value string) error {
	flag, ok := atlasVerbFlag(verb, name)
	if !ok {
		return nil
	}
	return flag.EmptyEnv.Check(cmdflags.EnvName(atlasNativeEnvPrefix, name), name, value)
}

func atlasVerbFlag(verb atlasVerb, name string) (atlasargs.Flag, bool) {
	for _, flag := range verb.flags {
		if flag.Name == name {
			return flag, true
		}
	}
	return atlasargs.Flag{}, false
}

// applyAtlasMigrateDownFormatProjectConfig resolves atlas.hcl env values for
// the format path with the same precedence the dedicated apply and status
// commands use: an explicitly changed flag wins, an unset flag falls back to
// the selected env.
func applyAtlasMigrateDownFormatProjectConfig(
	ctx context.Context,
	diagnostics io.Writer,
	opts *atlasMigrateDownFormatOptions,
	selected selectedAtlasProject,
) (
	project atlasProject,
	returnErr error,
) {
	if !selected.loaded {
		return atlasProject{}, nil
	}
	project = selected.project
	defer closeAtlasProjectOnError(&project, &returnErr)
	cfg := selected.targetConfig
	opts.config = cfg
	if err := dbcli.ReportIgnoredAtlasConstructs(ctx, diagnostics, cfg); err != nil {
		return project, err
	}
	opts.format = atlasDownEffective(
		opts.flagSet,
		"format",
		opts.format,
		cfg.StringValue(projectconfig.StringFormatMigrateDown),
	)
	opts.url = atlasDownEffective(
		opts.flagSet,
		"url",
		opts.url,
		cfg.StringValue(projectconfig.StringDatabaseURL),
	)
	opts.devURL = atlasDownEffective(
		opts.flagSet,
		"dev-url",
		opts.devURL,
		cfg.StringValue(projectconfig.StringDevURL),
	)
	opts.revisionsSchema = atlasDownEffective(
		opts.flagSet,
		"revisions-schema",
		opts.revisionsSchema,
		cfg.StringValue(projectconfig.StringMigrationRevisionsSchema),
	)
	opts.lockTimeout = atlasDownEffective(
		opts.flagSet,
		"lock-timeout",
		opts.lockTimeout,
		cfg.StringValue(projectconfig.StringMigrationLockTimeout),
	)
	dirFormat := cfg.StringValue(projectconfig.StringMigrationFormat)
	if dirFormat.Present {
		// The format path executes Atlas-format directories only, matching the
		// dedicated apply and status commands.
		if _, err := atlasMigrateDirFormatValue(dirFormat.Value); err != nil {
			return project, fmt.Errorf("atlas.hcl migration.format: %w", err)
		}
	}
	migrationDir := cfg.StringValue(projectconfig.StringMigrationDir)
	if !opts.flagSet.Changed("dir") && migrationDir.Present {
		if !project.Config.StringValue(projectconfig.StringMigrationDir).Present {
			// The Ptah file belongs to the working directory. An explicit Atlas
			// project path must not reinterpret a relative directory from that file.
			opts.rawDir = migrationDir.Value
			opts.dir = migrationDir.Value
			return project, nil
		}
		dir, err := project.resolveProjectMigrationDir(migrationDir.Value)
		if err != nil {
			return project, fmt.Errorf("atlas.hcl migration.dir: %w", err)
		}
		if len(dir.Query) > 0 {
			return project,
				fmt.Errorf("atlas.hcl migration.dir: migration directory URL query parameters are not supported for this command")
		}
		opts.rawDir = migrationDir.Value
		opts.dir = dir.Path
		opts.dirOptions = project.localOptions(dir)
	}
	return project, nil
}

func atlasDownEffective(
	flagSet *pflag.FlagSet,
	name,
	flagValue string,
	configValue projectconfig.Value[string],
) string {
	if flagSet.Changed(name) || !configValue.Present {
		return flagValue
	}
	return configValue.Value
}

func parseAtlasMigrateDownTarget(value string) (int64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		// No version: the run counts back from the last applied migration
		// instead, by the limit [atlasmigrate.DownStop.Limit] returns.
		return 0, nil
	}
	target, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid --to-version %q: %w", value, err)
	}
	if target < 0 {
		return 0, fmt.Errorf("--to-version must be greater than or equal to zero")
	}
	return target, nil
}

// resolveAtlasDownFormatTag turns --to-tag into the version the formatted
// rollback stops at.
//
// It exists because this path constructs its own execution rather than
// forwarding to the native command, so every option has to be applied here
// too. `migrate down` parses flags in two independent places -- the atlasargs
// mapper and parseAtlasMigrateDownFormatArgs -- and a fix to one is not a fix
// to the other, which is the whole reason the refusal tests always covered
// both paths (stokaro/ptah#1621).
//
// The revisions schema goes to the migrator as given, as the forwarded path
// hands it to the native command. The migrator then places Atlas's table where
// Atlas keeps it and refuses a history in another schema, so both paths give
// one answer; a schema resolved here would skip that refusal and report the
// tag as not found.
func resolveAtlasDownFormatTag(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	opts *atlasMigrateDownFormatOptions,
	migrations fs.FS,
) (int64, error) {
	// Both name where to stop. Preferring either silently would roll back to a
	// version the operator did not choose.
	if strings.TrimSpace(opts.toVersion) != "" {
		return 0, fmt.Errorf("--to-version and --to-tag both name where to stop; pass one")
	}
	resolver, err := migrator.NewFSMigrator(conn, migrations,
		migrator.WithMigrationDirFormat(migrationfile.DirFormatAtlas),
		migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: opts.config.EnvName}),
		migrator.WithAtlasVerbatimDescriptions(),
	)
	if err != nil {
		return 0, fmt.Errorf("error registering migrations: %w", err)
	}
	resolver = resolver.
		WithMigrationsTable(opts.revisionsSchema, "").
		WithMigrationsEngine(opts.migrationsEngine).
		WithRevisionTableFormat(migrator.RevisionTableFormatAtlas)
	return resolver.ResolveMigrationTag(ctx, opts.toTag)
}

// atlasMigrateDownLimitFlag is the native rollback flag the amount argument and
// the documented default forward to.
const atlasMigrateDownLimitFlag = "limit"

// atlasMigrateDownTarget is the native rollback `migrate down` forwards to,
// with the variables of [atlasMigrateDownUnboundFlags] unbound. The adapter
// decides which database, dev database and directory a run works on, from
// --url, --dev-url, --dir, their PTAH_* variables and atlas.hcl, as `migrate
// apply` and `migrate status` do. PTAH_DB_URL, PTAH_SHADOW_DB,
// PTAH_MIGRATIONS_DIR and PTAH_MIGRATION_LOCK_TIMEOUT belong to the native
// command: read here, they rolled back another database than the env's
// (stokaro/ptah#8412). The --format path reads none of them.
//
// The adapter also decides where every forwarded run stops, from the amount
// argument, --to-version and its PTAH_TO_VERSION, --to-tag, or the documented
// default, and forwards that stop typed. A variable the target read itself would be a
// second decision: a malformed PTAH_LIMIT would refuse a run the adapter had
// settled, and a PTAH_TARGET the --format path does not read would make the
// two paths stop at different versions. The variables that say where the
// history is are unbound on every forwarded target; see
// [atlasNativeHistoryOffTarget].
//
// The lock name is decided the same way: a forwarded run takes the default
// lock `migrate apply` takes, since Atlas registers no lock-name flag on this
// verb. Left bound, a PTAH_MIGRATION_LOCK_NAME exported for the native
// commands would still be read here, and an empty one refused, on a run that
// selects no name.
func atlasMigrateDownTarget() *cobra.Command {
	cmd := migratedown.NewMigrateDownCommand()
	for _, name := range atlasMigrateDownUnboundFlags {
		if err := cmdflags.DisableEnvBinding(cmd.Flags(), name); err != nil {
			panic(err)
		}
	}
	return cmd
}

// atlasMigrateDownUnboundFlags are the native flags whose environment binding
// [atlasMigrateDownTarget] disables. The adapter flags that forward to them
// carry [atlasargs.Flag.TargetEnvDisabled] from the same list, so the tree
// does not record a variable the target never reads as one that reaches it.
var atlasMigrateDownUnboundFlags = []string{
	atlasMigrateDownLimitFlag, "target", migratelock.NameFlag,
	"db-url", "shadow-db", "migrations-dir", "migration-lock-timeout",
}

// atlasMigrateDownAmount maps the amount argument to the native --limit. No
// argument forwards nothing, and [atlasMigrateDownStop] decides the default.
func atlasMigrateDownAmount(values []string) ([]string, error) {
	amount, err := atlasmigrate.ParseDownAmount(values)
	if err != nil {
		return nil, err
	}
	if amount == 0 {
		return nil, nil
	}
	return []string{"--" + atlasMigrateDownLimitFlag, strconv.FormatUint(amount, 10)}, nil
}

// atlasMigrateDownStop decides where a forwarded rollback stops, from the
// native arguments every Atlas value mapped to. With no amount, version or
// tag it forwards a limit of 1, the documented default; see
// [atlasmigrate.DownStop.Limit], which the --format path reads too.
func atlasMigrateDownStop(native []string) ([]string, error) {
	limitValue, limitGiven := atlasNativeArgValue(native, atlasMigrateDownLimitFlag)
	toVersion, toVersionGiven := atlasNativeArgValue(native, "target")
	toTag, toTagGiven := atlasNativeArgValue(native, "to-tag")
	stop := atlasmigrate.DownStop{
		ToVersion:      toVersion,
		ToVersionGiven: toVersionGiven,
		ToTag:          toTag,
		ToTagGiven:     toTagGiven,
	}
	if limitGiven {
		amount, err := strconv.ParseUint(limitValue, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("atlas migrate down: forwarded limit %q: %w", limitValue, err)
		}
		stop.Amount = amount
	}
	limit, err := stop.Limit()
	if err != nil {
		return nil, err
	}
	if limit == 0 || limitGiven {
		return native, nil
	}
	return append(native, "--"+atlasMigrateDownLimitFlag, strconv.FormatUint(limit, 10)), nil
}
