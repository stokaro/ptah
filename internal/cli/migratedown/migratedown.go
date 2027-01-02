// Package migratedown implements "ptah migrations down", which rolls back
// applied migrations to a target version against a live database.
package migratedown

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/config/projectconfig"
	"ptah.run/core/lintext"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/cliobs"
	"ptah.run/internal/cli/internal/cmdadapter"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/dirtyhint"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/cli/internal/migratelock"
	"ptah.run/internal/cli/internal/migraterun"
	"ptah.run/internal/cli/internal/migratetimeout"
	"ptah.run/internal/cli/internal/migrationsource"
	"ptah.run/internal/cli/internal/valuerounding"
	"ptah.run/internal/clisurface"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/devreach"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/flagvalue"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/onlineddl"
	"ptah.run/internal/preflight"
	"ptah.run/internal/readscope"
	"ptah.run/internal/repaircommand"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/rollbacklimit"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/urlname"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/shadow"
)

const (
	dbURLFlag                = "db-url"
	migrationsFlag           = "migrations-dir"
	targetFlag               = "target"
	toTagFlag                = "to-tag"
	limitFlag                = "limit"
	skipChecksFlag           = "skip-checks"
	planFlag                 = "plan"
	shadowDBFlag             = "shadow-db"
	dirFormatFlag            = "dir-format"
	atlasEnvFlag             = "atlas-env"
	dryRunFlag               = "dry-run"
	verboseFlag              = "verbose"
	confirmFlag              = "confirm"
	jsonFlag                 = "json"
	migrationLockTimeoutFlag = "migration-lock-timeout"
	lockTimeoutFlag          = "lock-timeout"
	statementTimeoutFlag     = "statement-timeout"
	preDownHookFlag          = "pre-down-hook"
	pgDumpToFlag             = "pg-dump-to"
	mySQLDumpToFlag          = "mysqldump-to"
	webhookFlag              = "webhook"
	plainHTTPFlag            = "plain-http"
	verifySumFlag            = "verify-sum"
)

type options struct {
	featureRuntime       engine.SchemaRuntime
	dbURL                string
	migrationsDir        string
	target               string
	shadowDB             string
	replay               dbcli.ReplayFlags
	toTag                string
	limit                uint64
	skipChecks           bool
	allowValueRounding   bool
	valueRounding        migrator.ValueRounding
	plan                 bool
	dirFormat            string
	atlasEnv             string
	dryRun               bool
	verbose              bool
	skipConfirm          bool
	jsonOutput           bool
	serverDetails        bool
	runner               string
	migrationLockTimeout string
	migrationLockName    string
	lockTimeout          string
	statementTimeout     string
	preDownHook          string
	preDownHookOrigin    string
	pgDumpTo             string
	mySQLDumpTo          string
	webhook              string
	plainHTTP            bool
	verifySum            bool
	connectTimeout       string
	configPath           string
	envName              string
	migrationsSchema     string
	migrationsTable      string
	migrationsEngine     string
	actor                string
	actorOrigin          string
	runReference         string
	revisionTableFormat  string
	logFormat            string
	logLevel             string
	metricsAddr          string
	// resolvedRunner is what runner names once ptah.yaml is merged under it.
	resolvedRunner migrateflags.Runner
	// lockName is the migration lock name the run selected, once the flag, its
	// environment variable and ptah.yaml are merged and a blank choice is
	// refused.
	lockName migratelock.Name
	// planExclude is the project's exclude list a --plan rollback applies,
	// and planExcludeSources names the file each selector came from.
	planExclude        []string
	planExcludeSources atlasfilter.ExcludeSources
	// allowUnmatchedExclude is the opt-in that turns the refusal of a --plan
	// selector that matched nothing into a warning.
	allowUnmatchedExclude bool
}

func NewMigrateDownCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "down",
		Short: "Roll back migrations to a specific version",
		Long: `Roll back database migrations to a specific target version.

This command applies down migrations to revert the database schema to an earlier
version. All migrations with versions higher than the target version will be
rolled back in reverse order.

The rollback needs a stop, and it has no default: --target names the version
(--target 0 rolls back every applied migration), --to-tag names a tag recorded
by "migrations tag", and --limit names how many of the last applied migrations
to roll back.

Each migration rollback is run in a transaction, so if any rollback fails, it will
be rolled back and the migration process will stop. With --runner golang-migrate,
a down file runs the way golang-migrate runs it: on PostgreSQL in the transactions
it opens itself, and a file of one statement without a transaction.

⚠️  WARNING: This operation can result in data loss! Make sure you have backups
before running down migrations in production.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			document := &migraterun.Document{
				Enabled:       opts.jsonOutput,
				Out:           cmd.OutOrStdout(),
				Command:       Command,
				Direction:     migrator.MigrationDirectionDown,
				ServerDetails: migraterun.NewServerDetails(cmd.Context(), opts.serverDetails),
			}
			if err := opts.replay.Attach(cmd); err != nil {
				return document.FailBeforeRun(cmd.Context(), err, opts.dryRun)
			}
			if err := migrateDownCommand(cmd, &opts, document); err != nil {
				return document.FailBeforeRun(cmd.Context(), err, opts.dryRun)
			}
			// The work is finite and it is done, so an interrupt arriving
			// between here and the process exit stopped nothing. See
			// cmdutil.ReportWorkFinished.
			cmdutil.ReportWorkFinished(cmd.Context())
			return nil
		},
	}
	registerFlags(cmd, &opts)
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

func registerFlags(cmd *cobra.Command, opts *options) {
	flags := cmd.Flags()
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	flags.StringVar(&opts.migrationsDir, migrationsFlag, "", "Local directory, or an oci://, s3://, gs:// or azureblob:// reference containing migration files (required)")
	flags.StringVar(&opts.target, targetFlag, "",
		"Version to roll back to; 0 rolls back every applied migration (this, --"+toTagFlag+" or --"+limitFlag+" is required)")
	flags.StringVar(&opts.shadowDB, shadowDBFlag, "", "Ephemeral shadow database URL where the rollback plan is replayed and verified before touching the target")
	dbcli.RegisterShadowReplayFlags(flags, &opts.replay)
	flags.StringVar(&opts.toTag, toTagFlag, "",
		"Migration tag to roll back to, resolved against the tags recorded by \"migrations tag\"")
	flags.Uint64Var(&opts.limit, limitFlag, 0,
		"Roll back only the last N applied migrations (0 sets no limit); exclusive with --"+targetFlag+" and --"+toTagFlag)
	// Read as unset, an empty variable leaves the stop to whatever else names
	// one, and a PTAH_TARGET=0 beside it rolls the whole history back. A stop
	// typed beside it decides the run, so there the empty value is unset; a
	// typed --limit 0, --target '' or --to-tag '' names no stop.
	dbcli.RefuseEmptyStopEnv(flags, targetFlag, "stop at --"+toTagFlag+" or --"+limitFlag, limitFlag, toTagFlag)
	dbcli.RefuseEmptyStopEnv(flags, limitFlag, "stop at --"+targetFlag+" or --"+toTagFlag, targetFlag, toTagFlag)
	dbcli.RefuseEmptyStopEnv(flags, toTagFlag, "stop at --"+targetFlag+" or --"+limitFlag, targetFlag, limitFlag)
	flags.BoolVar(&opts.skipChecks, skipChecksFlag, false,
		"Skip the pre-migration checks embedded in the down migrations being rolled back")
	valuerounding.RegisterApply(cmd, &opts.allowValueRounding)
	flags.BoolVar(&opts.plan, planFlag, false,
		"Derive the rollback from the schema difference instead of running the down migrations, "+
			"requires --"+shadowDBFlag)
	flags.StringVar(&opts.dirFormat, dirFormatFlag, string(migrationfile.DirFormatAuto), "Migration directory format: auto, ptah, or atlas")
	flags.StringVar(&opts.atlasEnv, atlasEnvFlag, "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	flags.BoolVar(&opts.dryRun, dryRunFlag, false, "Show what migrations would be rolled back without actually running them")
	flags.BoolVar(&opts.verbose, verboseFlag, false, "Enable verbose output")
	flags.BoolVar(&opts.skipConfirm, confirmFlag, false, "Skip confirmation prompt (use with caution!)")
	flags.BoolVar(&opts.jsonOutput, jsonFlag, false, "Print the run's evidence as one JSON document, on success and on failure; needs --confirm or --dry-run")
	// --json decides what standard output is, so it belongs to the invocation:
	// an environment that exported PTAH_JSON for another verb's document would
	// otherwise turn every rollback there into a JSON run.
	// A shell profile cannot grant permission to roll back a database.
	for _, name := range []string{confirmFlag, jsonFlag} {
		if err := cmdflags.DisableEnvBinding(flags, name); err != nil {
			panic(err)
		}
	}
	migraterun.RegisterServerDetailsFlag(flags, &opts.serverDetails)
	dbcli.RegisterRunnerFlag(flags, &opts.runner)
	flags.StringVar(&opts.migrationLockTimeout, migrationLockTimeoutFlag, "", "Timeout for acquiring the session-level migration advisory lock, such as 10s or 2m; "+
		"refused against a dialect that takes no such lock")
	migratelock.RegisterNameFlag(flags, &opts.migrationLockName)
	flags.StringVar(&opts.lockTimeout, lockTimeoutFlag, "", "Default per-migration lock timeout, such as 3s or 500ms")
	registerRollbackSafety(cmd, opts)
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	flags.BoolVar(
		&opts.verifySum,
		verifySumFlag,
		false,
		migrationsource.VerifySumUsage(
			"Require a sum file: a missing ptah.sum or atlas.sum is an error "+
				"(hashed directories always verify before rolling back)",
		),
	)
	flags.StringVar(&opts.logFormat, cliobs.LogFormatFlagName, "text", "Log format: text or json")
	flags.StringVar(&opts.logLevel, cliobs.LogLevelFlagName, "info", "Log level: debug, info, warn, or error")
	flags.StringVar(&opts.metricsAddr, cliobs.MetricsAddrFlagName, "", "Address for the Prometheus /metrics endpoint, such as :9090")
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterConfigFlag(flags, &opts.configPath)
	dbcli.RegisterEnvFlag(flags, &opts.envName)
	dbcli.RegisterAtlasProjectInternalFlags(flags)
	dbcli.RegisterMigrationsSchemaFlag(flags, &opts.migrationsSchema)
	dbcli.RegisterMigrationsTableFlag(flags, &opts.migrationsTable)
	dbcli.RegisterMigrationsEngineFlag(flags, &opts.migrationsEngine)
	dbcli.RegisterActorFlag(flags, &opts.actor, "migration log")
	dbcli.RegisterActorOriginFlag(flags, &opts.actorOrigin, "migration log")
	dbcli.RegisterRunReferenceFlag(flags, &opts.runReference, "migration log")
	dbcli.RegisterRevisionTableFormatFlag(flags, &opts.revisionTableFormat)
}

// resolveProjectOptions merges the project config under the flags. A command
// hook the config supplies is checked against the program policy here, before
// the command opens the database.
// rollbackVerificationShadow is the shadow database a file-based rollback is
// verified on, and empty under --plan. --plan takes the dev database for
// itself: it builds the target schema there to derive the plan from.
// Verifying a file-based rollback on it first would run exactly the down
// bodies --plan exists to bypass, and would fail on the migration with no down
// body that is the reason to reach for --plan at all (stokaro/ptah#1621).
func rollbackVerificationShadow(opts options) string {
	if opts.plan {
		return ""
	}
	return opts.shadowDB
}

func resolveProjectOptions(cmd *cobra.Command, opts options, projectCfg projectconfig.Config) (options, error) {
	opts.valueRounding = valuerounding.MigrationPolicy(cmd.Context(), opts.allowValueRounding)
	effectiveString := func(flagName, flagValue string, field projectconfig.StringField) string {
		return dbcli.EffectiveString(cmd, flagName, flagValue, projectCfg.StringValue(field))
	}
	opts.dbURL = effectiveString(dbURLFlag, opts.dbURL, projectconfig.StringDatabaseURL)
	migrationsDir, err := dbcli.EffectiveMigrationDir(cmd, migrationsFlag, opts.migrationsDir, projectCfg)
	if err != nil {
		return opts, err
	}
	opts.migrationsDir = migrationsDir
	opts.shadowDB = effectiveString(shadowDBFlag, opts.shadowDB, projectconfig.StringDevURL)
	// Only a run with a shadow database replays SQL: the verification of the
	// down files, and the rollback --plan derives.
	if typed := opts.replay.Typed(cmd); strings.TrimSpace(opts.shadowDB) == "" && typed != "" {
		return opts, fmt.Errorf("--%s is used only with --%s: a rollback without a shadow database replays no SQL",
			typed, shadowDBFlag)
	}
	opts.dirFormat = effectiveString(dirFormatFlag, opts.dirFormat, projectconfig.StringMigrationFormat)
	opts.atlasEnv = effectiveString(atlasEnvFlag, opts.atlasEnv, projectconfig.StringEnvName)
	// The runner decides how each down file runs, as it decides how
	// `migrations up` runs each up file, and both take it from one place. It
	// is parsed here, before the source is resolved, so a value that names no
	// runner is refused before an OCI reference is fetched.
	runner, err := dbcli.ResolveRunner(cmd, opts.runner, projectCfg)
	if err != nil {
		return opts, err
	}
	opts.resolvedRunner = runner
	// The command owns the opt-in, so it is resolved on every invocation and
	// before anything is read: a malformed value is refused whichever rollback
	// the run takes and whatever the selectors match.
	opts.allowUnmatchedExclude, err = atlasfilter.AllowUnmatchedExclude()
	if err != nil {
		return opts, err
	}
	// A rollback derived from the schema difference leaves the objects the
	// project excludes alone, as `schema apply` does; one that runs the down
	// files runs what they say, and has no exclusion to apply.
	if opts.plan {
		// A derived rollback has no include filter to apply.
		if err := dbcli.RefuseProjectInclude(projectCfg, "ptah migrations down --"+planFlag); err != nil {
			return opts, err
		}
		opts.planExclude, opts.planExcludeSources, err = dbcli.EffectiveExclude(cmd, "", nil, projectCfg, opts.featureRuntime.Selections())
		if err != nil {
			return opts, err
		}
	}
	opts.migrationLockTimeout = effectiveString(
		migrationLockTimeoutFlag,
		opts.migrationLockTimeout,
		projectconfig.StringMigrationMigrationLockTimeout,
	)
	opts.migrationLockName = effectiveString(
		migratelock.NameFlag,
		opts.migrationLockName,
		projectconfig.StringMigrationMigrationLockName,
	)
	// Before the run connects, so a blank choice is refused without opening the
	// target.
	opts.lockName, err = migratelock.ResolveName(
		migratelock.NameRequest(cmd, projectCfg.StringValue(projectconfig.StringMigrationMigrationLockName).Present, opts.dbURL),
		opts.migrationLockName,
	)
	if err != nil {
		return opts, err
	}
	opts.lockTimeout = effectiveString(lockTimeoutFlag, opts.lockTimeout, projectconfig.StringMigrationLockTimeout)
	opts.migrationsSchema = effectiveString(
		dbcli.MigrationsSchemaFlagName,
		opts.migrationsSchema,
		projectconfig.StringMigrationRevisionsSchema,
	)
	opts.migrationsTable = effectiveString(
		dbcli.MigrationsTableFlagName,
		opts.migrationsTable,
		projectconfig.StringMigrationRevisionsTable,
	)
	opts.revisionTableFormat = effectiveString(
		dbcli.RevisionTableFormatFlagName,
		opts.revisionTableFormat,
		projectconfig.StringMigrationRevisionFormat,
	)
	opts.connectTimeout = effectiveString(
		dbcli.ConnectTimeoutFlagName,
		opts.connectTimeout,
		projectconfig.StringMigrationConnectTimeout,
	)
	err = resolveRollbackSafety(cmd, &opts, projectCfg)
	return opts, err
}

// rollbackSettingValues carries the flag strings one rollback parses, so the
// parsers are one call at the call site rather than an error check each.
type rollbackSettingValues struct {
	lockTimeout          string
	statementTimeout     string
	migrationLockTimeout string
	connectTimeout       string
	// runner is parsed already, with the project options, and decides the
	// provider options.
	runner migrateflags.Runner
}

// parsedRollbackSettings is what those strings mean to the migrator.
type parsedRollbackSettings struct {
	timeouts             migrationfile.Timeouts
	migrationLockTimeout time.Duration
	connectTimeout       time.Duration
	// providerOptions load the directory the way its runner runs it, the same
	// for the rollback and for its verification on --shadow-db.
	providerOptions []migrator.FSProviderOption
}

// parseRollbackSettings turns the flag strings into migrator values, refusing
// on the first one that does not parse. `migrations up` reads the same
// vocabulary through parseMigrationSettings.
func parseRollbackSettings(values rollbackSettingValues) (parsedRollbackSettings, error) {
	timeouts, err := migrateflags.ParseMigrationTimeouts(values.lockTimeout, values.statementTimeout)
	if err != nil {
		return parsedRollbackSettings{}, err
	}
	migrationLockTimeout, err := migrateflags.ParseMigrationLockTimeout(values.migrationLockTimeout)
	if err != nil {
		return parsedRollbackSettings{}, err
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(values.connectTimeout)
	if err != nil {
		return parsedRollbackSettings{}, err
	}
	// The rollback reads the repeatable migrations only to refuse a database
	// that records one of them; it never runs one.
	providerOptions := []migrator.FSProviderOption{migrator.WithRepeatableMigrations()}
	if values.runner.TransactionOwner() == lintext.TransactionOwnerFile {
		providerOptions = append(providerOptions, migrator.WithOwnTransactions())
	}
	return parsedRollbackSettings{
		timeouts:             timeouts,
		migrationLockTimeout: migrationLockTimeout,
		connectTimeout:       connectTimeout,
		providerOptions:      providerOptions,
	}, nil
}

// Command is the command a run document names.
const Command = "migrations down"

// shadowDBNames names the target and the shadow database in an error the way
// the operator spelled them: --db-url and --shadow-db, or the Atlas CLI's
// --url and --dev-url, which ptah-compat's `migrate down` forwards here. It is
// the flags' counterpart of [typedCommand], which does the same for the
// command name.
func shadowDBNames(cmd *cobra.Command) urlname.Names {
	if cmdadapter.Forwarded(cmd) {
		return urlname.Names{}
	}
	return urlname.Names{Target: urlname.Flag("--" + dbURLFlag), Dev: urlname.Flag("--" + shadowDBFlag)}
}

// derivedRollbackHint is [WithDerivedRollbackHint] with the flags the operator
// spells on this surface.
func derivedRollbackHint(cmd *cobra.Command, err error) error {
	return WithDerivedRollbackHint(err, fmt.Sprintf("pass --%s with %s", planFlag, shadowDBNames(cmd).DevSource()))
}

// WithDerivedRollbackHint adds to err, when it refuses to roll back a migration
// that has no down section, the run that derives the rollback instead. how
// names the flags of that run. Any other error is returned as it is.
func WithDerivedRollbackHint(err error, how string) error {
	if _, missing := errors.AsType[*migrator.AtlasDownMissingError](err); !missing {
		return err
	}
	return fmt.Errorf("%w; to derive the rollback from the schema difference instead, %s", err, how)
}

// checkUnusedShadowDB opens the shadow database of a run that rolls nothing
// back, so verifies nothing: a --shadow-db given for this run that nothing
// answers on fails this run rather than the next one that has a rollback to
// verify. One from the project file's dev: key is left alone; see
// [dbcli.ChecksUnusedDevURL]. A docker:// URL is parsed and no container is
// started.
func checkUnusedShadowDB(cmd *cobra.Command, dialect, shadowDB string, timeout time.Duration) error {
	if !dbcli.ChecksUnusedDevURL(cmd, shadowDBFlag) {
		return nil
	}
	_, err := devreach.Server(cmd.Context(), dialect, shadowDBNames(cmd), shadowDB, timeout)
	return err
}

// typedCommand is the command a refusal names: [Command], or the spelling the
// operator typed on the surface that forwarded to it, such as `migrate down`.
func typedCommand(cmd *cobra.Command) string {
	if typed, forwarded := cmdadapter.ForwardedAs(cmd); forwarded {
		return typed
	}
	return Command
}

// errJSONNeedsConfirmation refuses a document run that would stop to ask a
// person: the caller reading the document cannot answer the prompt, and a run
// that ends at a declined prompt has no outcome the document can name.
var errJSONNeedsConfirmation = fmt.Errorf("--%s needs --%s or --%s: a run that prints a document for a program cannot stop to ask for confirmation",
	jsonFlag, confirmFlag, dryRunFlag)

//nolint:gocognit,gocyclo // Rollback selection and execution share one connection and error report.
func migrateDownCommand(cmd *cobra.Command, opts *options, document *migraterun.Document) error {
	if err := refuseFlagCombinations(cmd.Flags(), opts); err != nil {
		return err
	}
	if err := dbcli.CheckRunAttribution(opts.actor, opts.actorOrigin, opts.runReference); err != nil {
		return err
	}
	integrityPolicy, err := migrationintegrity.Resolve()
	if err != nil {
		return err
	}
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return err
	}
	if err := onlineddl.AuthorizeConfig(cmd.Context(), projectCfg.OnlineDDL); err != nil {
		return err
	}
	opts.featureRuntime, err = engineruntime.Resolve(cmd.Context())
	if err != nil {
		return err
	}
	resolvedOpts, err := resolveProjectOptions(cmd, *opts, projectCfg)
	if err != nil {
		return err
	}
	dbURL := resolvedOpts.dbURL
	migrationsDir := resolvedOpts.migrationsDir
	targetVersionValue := resolvedOpts.target
	migrationsSchema := resolvedOpts.migrationsSchema
	migrationsTable := resolvedOpts.migrationsTable

	runtime, err := startObservability(cmd, opts)
	if err != nil {
		return err
	}
	defer shutdownObservability(runtime)
	// Under --json the document is the output, so everything written for a
	// person goes to standard error.
	emit := cliobs.NewEmitter(humanOutput(cmd, opts), runtime)

	if dbURL == "" {
		return dbcli.MissingProjectValue(projectCfg, fmt.Errorf("database URL is required"))
	}

	lockRequest := migratelock.NewRequests(
		cmd,
		dbURL,
		projectCfg.StringValue(projectconfig.StringMigrationMigrationLockTimeout).Present,
		projectCfg.StringValue(projectconfig.StringMigrationMigrationLockName).Present,
	)
	if err := lockRequest.DecideFromURL(); err != nil {
		return err
	}

	if migrationsDir == "" {
		return dbcli.MissingProjectValue(projectCfg, fmt.Errorf("migrations directory is required"))
	}
	if err := requireStop(cmd.Flags(), opts, targetVersionValue); err != nil {
		return err
	}

	dirFormat, err := migrationfile.ParseDirFormat(resolvedOpts.dirFormat)
	if err != nil {
		return err
	}
	source, err := migrationsource.Resolve(cmd.Context(), migrationsDir, migrationsource.Options{
		DirFormat: dirFormat,
		PlainHTTP: opts.plainHTTP,
	})
	if err != nil {
		return err
	}
	migrationsFS := source.FileSystem
	document.ServerDetails.Options.Source = migrationsFS
	migrationsDir = source.Display
	dirFormat = source.DirFormat

	// The integrity gate runs before the database connection, before the
	// confirmation prompt, and before any rollback SQL is read: a run that is
	// going to refuse must not first ask the operator to type YES, and must not
	// hold a connection while it decides. `migrations up` verifies here too.
	// Without the gate on `down`, a rewritten `_init.down.sql` under a stale
	// ptah.sum executes at exit 0 while `up` on the same directory exits 2.
	//
	// --verify-sum adds the half the always-on gate deliberately does not
	// cover: a directory carrying NO sum passes the gate, because there is no
	// recorded intent to compare it against, and this flag is the spelling that
	// demands one. It also qualifies what a
	// verification through a movable OCI tag actually established, which is the
	// same sentence `up` prints — shared, not copied, so the destructive verb
	// cannot say less than the constructive one.
	//
	// integrityPolicy was resolved at the command boundary, above, so the
	// escape hatch is decided once for the whole invocation rather than read
	// again here.
	if err := migrationsource.Verify(
		cmd.Context(), cmd.ErrOrStderr(), emit, runtime, source, dirFormat, integrityPolicy,
		migrationsource.VerifyOptions{RequireSum: opts.verifySum, Verbose: opts.verbose},
	); err != nil {
		return err
	}

	revisionFormat, err := migrateflags.ParseRevisionTableFormat(resolvedOpts.revisionTableFormat)
	if err != nil {
		return err
	}

	if opts.verbose {
		emit.Printf("Connecting to database: %s\n", dburldisplay.Format(dbURL))
	}

	settings, err := parseRollbackSettings(rollbackSettingValues{
		lockTimeout:          resolvedOpts.lockTimeout,
		statementTimeout:     resolvedOpts.statementTimeout,
		migrationLockTimeout: resolvedOpts.migrationLockTimeout,
		connectTimeout:       resolvedOpts.connectTimeout,
		runner:               resolvedOpts.resolvedRunner,
	})
	if err != nil {
		return err
	}

	conn, err := connectTarget(cmd, projectCfg, dbURL, settings.timeouts, settings.connectTimeout)
	if err != nil {
		return err
	}
	defer dbschema.CloseAndWarn(conn)
	// From here on every document names the server that answered, including
	// the document of a run that fails before it selects anything.
	document.Dialect = conn.Info().Dialect

	// Before any migrator call: reading the status initializes the revision
	// table, and a decision taken after the first write answers nothing.
	if err := decideConnected(cmd, projectCfg, lockRequest, conn, settings.timeouts); err != nil {
		return err
	}

	// Set dry run mode if requested
	conn.SchemaWriter().SetDryRun(opts.dryRun)

	mig, err := newDownMigrator(downMigratorSpec{
		toolOutput: cliobs.NewOutputWriter(humanOutput(cmd, opts), runtime, "online DDL output"),
		conn:       conn, migrationsFS: migrationsFS, emit: emit, projectCfg: projectCfg, opts: opts, resolved: resolvedOpts,
		settings: settings, runtime: runtime, dirFormat: dirFormat, revisionFormat: revisionFormat,
		migrationsSchema: migrationsSchema, migrationsTable: migrationsTable,
	})
	if err != nil {
		return err
	}
	document.Migrator = mig
	targetVersion, err := typedTargetVersion(cmd.Flags(), mig, targetVersionValue)
	if err != nil {
		return err
	}

	// Before the lock, so a run that waits for it has said which lock it waits
	// for.
	writeDownBanner(emit, downBanner{
		dryRun:        opts.dryRun,
		dbURL:         dbURL,
		dialect:       conn.Info().Dialect,
		migrationsDir: migrationsDir,
		dirFormat:     dirFormat,
		lockName:      resolvedOpts.lockName,
	})

	// The run holds the migration lock from its first read: reading the status
	// initializes the revision metadata, and a rollback decided on a history
	// another runner is changing answers nothing. Each operation of mig called
	// with the context of cmd below runs under this lock and takes no second
	// one. A confirmation prompt is the exception: a person reading the plan
	// must not hold back every other runner of the lock, so the lock is
	// released before the prompt, and the rollback takes it again and checks
	// under it that the migrations above the target are still the ones shown.
	// The run reports once the lock is released, through report.
	outer := cmd.Context()
	var confirmed *rollbackRun
	var report downReport
	err = mig.HoldMigrationLock(outer, "migrate down", func(ctx context.Context) error {
		cmd.SetContext(ctx)
		defer cmd.SetContext(outer)

		// Resolved before the target line, so the line reports the version
		// the rollback stops at rather than the numeric default a tag or a
		// limit replaced.
		tagResolution := downTagResolution{
			toTag: resolvedOpts.toTag, conn: conn, migrationsFS: migrationsFS, dirFormat: dirFormat,
			migrationsSchema: migrationsSchema, migrationsTable: migrationsTable,
			migrationsEngine: opts.migrationsEngine, revisionFormat: revisionFormat,
		}
		if targetVersion, err = resolveStop(cmd, emit, mig, opts.limit, targetVersion, tagResolution); err != nil {
			return err
		}
		emit.Printf("Target version: %s\n", mig.VersionLabel(targetVersion))
		emit.Println()

		status, err := rollbackStatus(cmd.Context(), mig, emit, tagResolution.hintReading().Selection())
		if err != nil {
			return err
		}

		if status.CurrentVersion <= targetVersion {
			if err := checkUnusedShadowDB(cmd, conn.Info().Dialect, resolvedOpts.shadowDB, settings.connectTimeout); err != nil {
				return err
			}
			report, err = finishDownAtOrBelowTarget(cmd.Context(), downNoopInputs{
				migrator:      mig,
				runtime:       runtime,
				emit:          emit,
				document:      document,
				dialect:       conn.Info().Dialect,
				status:        status,
				targetVersion: targetVersion,
				dryRun:        opts.dryRun,
			})
			return err
		}

		// Get applied migrations from the database
		appliedMigrations, err := mig.GetAppliedMigrations(cmd.Context())
		if err != nil {
			return fmt.Errorf("error getting applied migrations: %w", err)
		}

		// Calculate which migrations will be rolled back
		migrationsToRollback := versionsAboveTarget(appliedMigrations, targetVersion)

		emitRollbackPlan(emit, opts, mig, status.CurrentVersion, targetVersion, migrationsToRollback)

		if err := verifyRollbackOnShadow(cmd.Context(), shadowVerification{
			targetConnection: conn,
			shadowDB:         rollbackVerificationShadow(resolvedOpts),
			migrationsFS:     migrationsFS,
			currentVersion:   status.CurrentVersion,
			targetVersion:    targetVersion,
			dirFormat:        dirFormat,
			atlasEnv:         resolvedOpts.atlasEnv,
			connectTimeout:   settings.connectTimeout,
			skipChecks:       resolvedOpts.skipChecks,
			valueRounding:    resolvedOpts.valueRounding,
			providerOptions:  settings.providerOptions,
			revisionFormat:   revisionFormat,
			trust:            dbcli.ShadowReplayTrust(cmd.Context()),
			migrationsEngine: resolvedOpts.migrationsEngine,
		}, emit); err != nil {
			return derivedRollbackHint(cmd, err)
		}

		inputs := rollbackInputs{
			migrationsFS: migrationsFS, targetVersion: targetVersion, targetLabel: mig.VersionLabel(targetVersion),
			dirFormat: dirFormat,
			atlasEnv:  resolvedOpts.atlasEnv, connectTimeout: settings.connectTimeout,
			migrationsTable: migrationsTable, migrationsSchema: migrationsSchema, providerOptions: settings.providerOptions,
			revisionFormat: revisionFormat,
		}
		derived, err := planRollback(cmd, projectCfg, resolvedOpts, newDynamicRollback(resolvedOpts, opts, conn, inputs), emit)
		if err != nil {
			return err
		}

		run := rollbackRun{
			opts: opts, resolved: resolvedOpts, migrator: mig, conn: conn, runtime: runtime, emit: emit,
			document: document, dbURL: dbURL, selected: migrationsToRollback, derived: derived, inputs: inputs,
			currentVersion: status.CurrentVersion,
		}
		if rollbackPrompts(opts) {
			confirmed = &run
			return nil
		}
		var runErr error
		report, runErr = runRollback(cmd, run)
		return runErr
	})
	if report != nil {
		return report(cmd.Context(), err)
	}
	if err != nil || confirmed == nil {
		return err
	}
	return confirmAndRollBack(cmd, *confirmed)
}

// confirmAndRollBack asks for confirmation with the migration lock released,
// then takes the lock again and rolls back what run selected, rechecking under
// the lock that it is still what the prompt showed.
func confirmAndRollBack(cmd *cobra.Command, run rollbackRun) error {
	ok, err := confirmRollbackPrompt(cmd, run.opts, rollbackSpan{
		current: run.migrator.VersionLabel(run.currentVersion),
		target:  run.migrator.VersionLabel(run.inputs.targetVersion),
		rolled:  run.migrator.VersionLabels(run.selected),
	})
	if err != nil || !ok {
		return err
	}
	run.recheck = true
	outer := cmd.Context()
	var report downReport
	err = run.migrator.HoldMigrationLock(outer, "migrate down", func(ctx context.Context) error {
		cmd.SetContext(ctx)
		defer cmd.SetContext(outer)
		var runErr error
		report, runErr = runRollback(cmd, run)
		return runErr
	})
	if report == nil {
		return err
	}
	return report(cmd.Context(), err)
}

// recheckConfirmed reads the applied migrations again and refuses with a
// [*confirmedRollbackChangedError] when the ones above target are not the
// confirmed ones. A person confirmed rolling back these versions and no
// others; another runner may have applied or rolled back one while the prompt
// waited without the lock. The caller holds the lock.
func recheckConfirmed(ctx context.Context, mig *migrator.Migrator, target int64, confirmed []int64) error {
	applied, err := mig.GetAppliedMigrations(ctx)
	if err != nil {
		return fmt.Errorf("error getting applied migrations: %w", err)
	}
	now := newestFirst(versionsAboveTarget(applied, target))
	if want := newestFirst(confirmed); !slices.Equal(now, want) {
		return &confirmedRollbackChangedError{
			target:    mig.VersionLabel(target),
			confirmed: mig.VersionLabels(want),
			applied:   mig.VersionLabels(now),
		}
	}
	return nil
}

// confirmedRollbackChangedError reports that the migrations applied above the
// target changed between the confirmation prompt and the rollback. It is
// returned before any statement runs.
type confirmedRollbackChangedError struct {
	// The versions are named as [migrator.Migrator.VersionLabel] names them,
	// as the confirmation prompt printed them.
	target             string
	confirmed, applied []string
}

func (e *confirmedRollbackChangedError) Error() string {
	return fmt.Sprintf("the rollback to version %s was confirmed for the applied migrations %v, "+
		"and the migrations applied above version %s are now %v; nothing was rolled back. "+
		"Run migrations down again to confirm the rollback of the database as it is now",
		e.target, e.confirmed, e.target, e.applied)
}

// rollbackPrompts reports whether the run asks for confirmation before it
// rolls back.
func rollbackPrompts(opts *options) bool {
	return !opts.dryRun && !opts.skipConfirm
}

// downMigratorSpec is what the rollback's migrator is built from.
type downMigratorSpec struct {
	toolOutput       io.Writer
	conn             *dbschema.DatabaseConnection
	migrationsFS     fs.FS
	emit             cliobs.Emitter
	projectCfg       projectconfig.Config
	opts             *options
	resolved         options
	settings         parsedRollbackSettings
	runtime          *cliobs.Runtime
	dirFormat        migrationfile.DirFormat
	revisionFormat   migrator.RevisionTableFormat
	migrationsSchema string
	migrationsTable  string
}

// newDownMigrator builds the migrator that reads the history and rolls it
// back, under the lock name and timeout the run resolved.
func newDownMigrator(spec downMigratorSpec) (*migrator.Migrator, error) {
	interceptor := downOnlineDDLInterceptor(spec.emit, spec.projectCfg, spec.opts.dryRun).WithOutput(spec.toolOutput)
	mig, err := migrator.NewFSMigrator(
		spec.conn,
		spec.migrationsFS,
		append([]migrator.FSProviderOption{
			migrator.WithStatementInterceptor(interceptor),
			migrator.WithMigrationDirFormat(spec.dirFormat),
			migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: spec.resolved.atlasEnv}),
		}, spec.settings.providerOptions...)...,
	)
	if err != nil {
		return nil, fmt.Errorf("error registering migrations: %w", err)
	}
	return mig.WithMigrationsTable(spec.migrationsSchema, spec.migrationsTable).
		WithMigrationsEngine(spec.opts.migrationsEngine).
		WithActor(spec.opts.actor).
		WithActorOrigin(spec.opts.actorOrigin).
		WithRunReference(spec.opts.runReference).
		WithMigrationLog(spec.projectCfg.Migration.MigrationLogEnabled()).
		WithRevisionTableFormat(spec.revisionFormat).
		WithSkipChecks(spec.resolved.skipChecks).
		WithValueRounding(spec.resolved.valueRounding).
		WithDefaultTimeouts(spec.settings.timeouts).
		WithMigrationLockTimeout(spec.settings.migrationLockTimeout).
		WithMigrationLockName(spec.resolved.lockName.Value).
		WithLogger(spec.runtime.Logger()).
		WithObserver(spec.runtime.Observer()), nil
}

// rollbackRun is what the rollback and its report need once the operator has
// confirmed it. The report uses document and emit after the migration lock is
// released.
type rollbackRun struct {
	opts     *options
	resolved options
	migrator *migrator.Migrator
	conn     *dbschema.DatabaseConnection
	runtime  *cliobs.Runtime
	emit     cliobs.Emitter
	document *migraterun.Document
	dbURL    string
	// selected is the versions above the target the run read, and the
	// versions a --plan rollback was derived for.
	selected []int64
	// derived is the plan of a --plan rollback, derived before the prompt.
	derived shadow.DynamicRollbackPlan
	inputs  rollbackInputs
	// currentVersion is the version the run read before the prompt.
	currentVersion int64
	// recheck is set when the run released the migration lock for the
	// confirmation prompt and holds it again. A rollback through the down
	// bodies then reads the applied migrations again before anything else and
	// refuses when the ones above the target are not the ones the prompt
	// showed; a --plan rollback always does, through
	// [migrator.Migrator.MigrateDownDerived].
	recheck bool
}

// downReport reports a run of migrations down once the migration lock it ran
// under is released: in the document under --json, and in the closing lines.
// runErr is the outcome of the run and of the lock together, because a lock
// lost or not released fails a run whose statements all committed, and a report
// written while the lock was held could not say so.
type downReport func(ctx context.Context, runErr error) error

// runRollback rolls back and reads the history it left, under the migration
// lock the caller holds. Its error is the rollback's, and the caller passes the
// lock's outcome of it to the report.
func runRollback(cmd *cobra.Command, r rollbackRun) (downReport, error) {
	mig := r.migrator
	// The plan the migrator selects under its lock is what the document
	// reports, and none when it selected nothing there. A derived rollback
	// reports the versions it was derived for until the migrator selects them
	// under its lock: a dry run takes no lock, and a run whose target changed
	// is refused before the selection.
	var plan *migrator.MigrationPlan
	if r.resolved.plan {
		plan = &migrator.MigrationPlan{Direction: migrator.MigrationDirectionDown, Versions: newestFirst(r.selected)}
	}
	preflightHook := capturePlan(&plan, dbcli.CombineMigrationHooks(rollbackOwnerHook(r),
		downPreflightHook(cmd, r.opts, r.runtime, r.conn, mig.KeyedByPosition(), r.dbURL, r.resolved, r.emit)))

	// Run down migrations, once the versions the prompt showed are still the
	// applied ones: refused here, before the migrator's own checks, a rollback
	// another runner emptied in the meantime is not reported as done.
	var runErr error
	if r.recheck && !r.resolved.plan {
		runErr = recheckConfirmed(cmd.Context(), mig, r.inputs.targetVersion, r.selected)
	}
	if runErr == nil {
		runErr = executeRollback(cmd, buildRollbackExecution(r, preflightHook))
	}
	if runErr != nil {
		runErr = derivedRollbackHint(cmd, fmt.Errorf("error running down migrations: %w", runErr))
	}

	// The final status read does not inherit the cancelation: a rollback that
	// committed before an interrupt still reports the version it left behind.
	// It is read after a failure too, because the run that stopped is the one
	// whose caller most needs to know what the database holds.
	finalStatus, statusErr := mig.GetMigrationStatus(context.WithoutCancel(cmd.Context()))
	if statusErr != nil {
		finalStatus = nil
	}
	report := &rollbackReport{run: r, plan: plan, finalStatus: finalStatus, statusErr: statusErr}
	return report.finish, runErr
}

// rollbackOwnerHook refuses a rollback that gives an object back to a role this
// connection may not name, before a backup hook or a statement runs. A derived
// rollback runs the statements of its plan instead of the down files.
func rollbackOwnerHook(r rollbackRun) migrator.PreMigrationHook {
	if !r.resolved.plan {
		return atlasschema.RollbackOwnerHook(r.migrator, r.conn)
	}
	return func(ctx context.Context, _ migrator.MigrationPlan) error {
		return atlasschema.RefuseRollbackOwners(ctx, r.conn, r.derived.Statements)
	}
}

// rollbackReport is what a rollback leaves to report once the migration lock
// it ran under is released.
type rollbackReport struct {
	run         rollbackRun
	plan        *migrator.MigrationPlan
	finalStatus *migrator.MigrationStatus
	statusErr   error
}

// finish is the rollback's [downReport].
func (rr *rollbackReport) finish(ctx context.Context, runErr error) error {
	r := rr.run
	opts, emit := r.opts, r.emit
	// Last on every path from here, so it follows any line that says success.
	// Under --json the document carries the same report.
	if !opts.jsonOutput {
		defer emitLostLogEntries(emit, r.migrator)
	}
	if err := r.document.Write(ctx, migrator.RunEvidence{
		Plan: rr.plan, After: rr.finalStatus, Err: runErr, DryRun: opts.dryRun,
	}); err != nil {
		return errors.Join(runErr, err)
	}
	if runErr != nil {
		return r.document.ServerDetails.Explain(runErr)
	}
	if rr.statusErr != nil {
		return fmt.Errorf("error getting final migration status: %w", rr.statusErr)
	}

	emitMigrateDownSummary(emit, opts, r.migrator, r.inputs.targetVersion, r.selected, rr.finalStatus)

	return nil
}

// capturePlan records the plan the migrator selected under its lock in *into,
// then runs next. The hook is the one place the migrator hands a rollback's
// selection out, and it runs before any rollback SQL does.
func capturePlan(into **migrator.MigrationPlan, next migrator.PreMigrationHook) migrator.PreMigrationHook {
	return func(ctx context.Context, plan migrator.MigrationPlan) error {
		*into = &plan
		if next == nil {
			return nil
		}
		return next(ctx, plan)
	}
}

// humanOutput selects where this command's human-facing output goes.
func humanOutput(cmd *cobra.Command, opts *options) io.Writer {
	if opts.jsonOutput {
		return cmd.ErrOrStderr()
	}
	return cmd.OutOrStdout()
}

// refuseMalformedTarget refuses an empty --target before the command connects.
// Any other text goes to [migrator.Migrator.ResolveVersion] once the directory
// is read, because -5 or 00 can be the version of an Atlas file, so only the
// directory can say a text names nothing.
func refuseMalformedTarget(value string) error {
	if value == "" {
		return fmt.Errorf("invalid target version %q: the target is empty", value)
	}
	return nil
}

// errNoStop refuses a rollback that names no stop; see [requireStop].
var errNoStop = fmt.Errorf("name where the rollback stops: pass --%s <version> (--%s 0 rolls back every applied migration), "+
	"--%s <tag> or --%s <n>; \"ptah migrations status\" lists the applied versions",
	targetFlag, targetFlag, toTagFlag, limitFlag)

// requireStop refuses a rollback that names no stop: none of --target, a
// --to-tag naming a tag, or a --limit above 0, typed or set by its variable.
// The rollback has no default stop, because a default of version 0 rolls back
// every applied migration, the largest rollback there is, on a run that asked
// for none in particular. A --target that is given goes to
// [refuseMalformedTarget]. It runs once the database URL and the directory are
// known to be given, so a run missing those is told about them first, and
// before the directory is read or the database connected.
func requireStop(flags *pflag.FlagSet, opts *options, target string) error {
	if flags.Changed(targetFlag) {
		return refuseMalformedTarget(target)
	}
	if opts.toTag != "" || opts.limit > 0 {
		return nil
	}
	// A --limit of 0 is a value, so it is not refused as empty, but it sets no
	// limit; the refusal names where the 0 came from.
	if env, fromEnv := cmdflags.AppliedEnvName(flags, limitFlag); fromEnv {
		return fmt.Errorf("%s=0 names no stop: %w", env, errNoStop)
	}
	if cmdflags.SetOnCommandLine(flags, limitFlag) {
		return fmt.Errorf("--%s 0 names no stop: %w", limitFlag, errNoStop)
	}
	return errNoStop
}

// typedTargetVersion resolves --target against the directory mig read. With
// no --target, --to-tag or --limit names the stop, and resolveStop replaces
// the 0 it returns under the lock; see [requireStop].
func typedTargetVersion(flags *pflag.FlagSet, mig *migrator.Migrator, target string) (int64, error) {
	if !flags.Changed(targetFlag) {
		return 0, nil
	}
	version, err := mig.ResolveVersion(target)
	if err != nil {
		return 0, fmt.Errorf("invalid target version %q: %w", target, err)
	}
	return version, nil
}

// refuseFlagCombinations refuses, before anything is read or connected, the
// flag combinations the command cannot run with: --json without --confirm or
// --dry-run, see [errJSONNeedsConfirmation], and --limit beside a flag that
// names where the rollback stops, see [limitBesideStop].
func refuseFlagCombinations(flags *pflag.FlagSet, opts *options) error {
	if opts.jsonOutput && !opts.skipConfirm && !opts.dryRun {
		return errJSONNeedsConfirmation
	}
	for _, stop := range []string{targetFlag, toTagFlag} {
		if err := limitBesideStop(flags, opts, stop); err != nil {
			return err
		}
	}
	return nil
}

// limitBesideStop settles --limit against stop, --target or --to-tag. Each
// names where the rollback stops and none outranks the other, so the two are
// refused together, as `migrations up` refuses --limit beside --to-version. A
// flag typed on the command line decides the run and withdraws the other's
// environment value, as [cmdflags.ExclusiveValues] does; two values from the
// environment alone are refused naming both variables.
//
// A limit of 0 sets no limit and an empty --to-tag names no tag, so neither
// takes part. A --target takes part whatever its value once it is given: 0, its
// default, is the version the whole history rolls back to, so it is a stop
// rather than the absence of one, which is why this does not read the flag's
// default as no value the way [cmdflags.ExclusiveValues] does.
func limitBesideStop(flags *pflag.FlagSet, opts *options, stop string) error {
	stopGiven := flags.Changed(stop)
	if stop == toTagFlag {
		stopGiven = opts.toTag != ""
	}
	if opts.limit == 0 || !stopGiven {
		return nil
	}
	limitTyped := cmdflags.SetOnCommandLine(flags, limitFlag)
	stopTyped := cmdflags.SetOnCommandLine(flags, stop)
	switch {
	case limitTyped && stopTyped:
		return fmt.Errorf("--%s and --%s both name where to stop; pass one", limitFlag, stop)
	case limitTyped:
		return cmdflags.WithdrawEnvValue(flags, stop)
	case stopTyped:
		return cmdflags.WithdrawEnvValue(flags, limitFlag)
	}
	limitEnv, _ := cmdflags.AppliedEnvName(flags, limitFlag)
	stopEnv, _ := cmdflags.AppliedEnvName(flags, stop)
	return fmt.Errorf("%s and %s both name where to stop; unset one", limitEnv, stopEnv)
}

// resolveStop returns the version the rollback stops at: the one --to-tag
// names, or with --limit the one below the last limit applied migrations, read
// from the history the run's migration lock holds still. With neither it is
// target, the --target value. A tag names a directory state, so it is
// resolved under the lock too.
func resolveStop(
	cmd *cobra.Command,
	emit cliobs.Emitter,
	mig *migrator.Migrator,
	limit uint64,
	target int64,
	tag downTagResolution,
) (int64, error) {
	if tag.toTag != "" {
		return resolveDownTag(cmd, emit, tag)
	}
	if limit == 0 {
		return target, nil
	}
	applied, err := mig.GetAppliedMigrations(cmd.Context())
	if err != nil {
		return 0, fmt.Errorf("error getting applied migrations: %w", err)
	}
	return rollbacklimit.Target(applied, limit), nil
}

// emitMigrateDownSummary says how the rollback ended.
func emitMigrateDownSummary(
	emit cliobs.Emitter,
	opts *options,
	mig *migrator.Migrator,
	targetVersion int64,
	migrationsToRollback []int64,
	finalStatus *migrator.MigrationStatus,
) {
	emit.Println()
	if opts.dryRun {
		emit.Println("✅ Dry run completed successfully!")
		emit.Printf("Would have rolled back to version: %s\n", mig.VersionLabel(targetVersion))
		if len(migrationsToRollback) > 0 {
			emit.Printf("Would have rolled back these migrations: %v\n", mig.VersionLabels(migrationsToRollback))
		}
		return
	}
	emit.Println("✅ Migration rollback completed successfully!")
	emit.Printf("Database is now at version: %s\n", mig.VersionLabel(finalStatus.CurrentVersion))
}

// emitLostLogEntries tells a person that the migration log did not get
// everything the rollback tried to write. Without --json this and the warnings
// above it are the whole report.
func emitLostLogEntries(emit cliobs.Emitter, mig *migrator.Migrator) {
	if notice := dbcli.LostLogEntriesNotice(mig.MigrationLogReport()); notice != "" {
		emit.Println(notice)
	}
}

// decideConnected refuses, against the server the run reached, the requests
// that server may not carry: the migration lock, and timeouts for every
// migration.
func decideConnected(
	cmd *cobra.Command,
	projectCfg projectconfig.Config,
	lockRequest migratelock.Requests,
	conn *dbschema.DatabaseConnection,
	timeouts migrationfile.Timeouts,
) error {
	if err := lockRequest.DecideSession(conn); err != nil {
		return err
	}
	server := conn.Info()
	return newTimeoutRequest(cmd, projectCfg, lockRequest.Timeout.DBURL).Decide(server.Dialect, server.Capabilities, timeouts)
}

// newTimeoutRequest is the run-wide timeout input of this command against
// dbURL.
func newTimeoutRequest(cmd *cobra.Command, projectCfg projectconfig.Config, dbURL string) migratetimeout.Request {
	return migratetimeout.Request{
		Cmd:                 cmd,
		LockFlag:            lockTimeoutFlag,
		StatementFlag:       statementTimeoutFlag,
		LockFromConfig:      projectCfg.StringValue(projectconfig.StringMigrationLockTimeout).Present,
		StatementFromConfig: projectCfg.StringValue(projectconfig.StringMigrationStatementTimeout).Present,
		DBURL:               dbURL,
	}
}

// connectTarget refuses run-wide timeouts the dialect dbURL names cannot
// carry, and connects. The refusal comes first: connecting is what creates a
// sqlite:// target's file.
func connectTarget(
	cmd *cobra.Command,
	projectCfg projectconfig.Config,
	dbURL string,
	timeouts migrationfile.Timeouts,
	connectTimeout time.Duration,
) (*dbschema.DatabaseConnection, error) {
	if err := newTimeoutRequest(cmd, projectCfg, dbURL).DecideFromURL(timeouts); err != nil {
		return nil, err
	}
	connectCtx, cancelConnect := dbcli.ConnectContext(cmd.Context(), connectTimeout)
	defer cancelConnect()
	conn, err := dbschema.ConnectToDatabase(connectCtx, dbURL)
	if err != nil {
		return nil, fmt.Errorf("error connecting to database: %w", errorkind.TargetConnection(err))
	}
	return conn, nil
}

// newestFirst returns versions highest first, the order the migrator selects
// a rollback in, as a slice of its own.
func newestFirst(versions []int64) []int64 {
	sorted := slices.Clone(versions)
	slices.SortFunc(sorted, func(a, b int64) int { return cmp.Compare(b, a) })
	return sorted
}

func versionsAboveTarget(appliedMigrations []int64, targetVersion int64) []int64 {
	var versions []int64
	for _, version := range appliedMigrations {
		if version > targetVersion {
			versions = append(versions, version)
		}
	}
	return versions
}

// emitRollbackPlan prints what the rollback selected, and under --verbose the
// versions it selected and the span they cover.
func emitRollbackPlan(
	emit cliobs.Emitter,
	opts *options,
	mig *migrator.Migrator,
	currentVersion, targetVersion int64,
	versions []int64,
) {
	emit.Printf("Migrations to roll back: %d\n", len(versions))
	if opts.verbose {
		emit.Printf("Will roll back from version %s to %s\n", mig.VersionLabel(currentVersion), mig.VersionLabel(targetVersion))
		if len(versions) > 0 {
			emit.Printf("Specific migrations to rollback: %v\n", mig.VersionLabels(versions))
		}
	}
	emit.Println()
}

// downNoopInputs is what the run with nothing to roll back needs to finish.
type downNoopInputs struct {
	migrator      *migrator.Migrator
	runtime       *cliobs.Runtime
	emit          cliobs.Emitter
	document      *migraterun.Document
	dialect       string
	status        *migrator.MigrationStatus
	targetVersion int64
	dryRun        bool
}

// rollbackStatus reads and prints the migration status a rollback starts
// from, and refuses a rollback over a revision a failed or interrupted run
// left, with the command that ends that revision, before the version decides
// anything.
//
// A revision a rollback left dirty is not applied, so the version reads as
// already rolled back over it, and the branch that answers a database at or
// below its target would report the rollback done. The refusal is the
// migrator's, the one every run issues, so this branch and the rollback refuse
// the same rows. Its recovery command carries selection, the flags that read
// the directory and the revision table the rollback reads.
func rollbackStatus(
	ctx context.Context,
	mig *migrator.Migrator,
	emit cliobs.Emitter,
	selection repaircommand.Selection,
) (*migrator.MigrationStatus, error) {
	status, err := mig.GetMigrationStatus(ctx)
	if err != nil {
		return nil, fmt.Errorf("error getting migration status: %w", err)
	}
	emit.Printf("Current version: %s\n", mig.VersionLabel(status.CurrentVersion))
	emit.Printf("Total migrations: %d\n", status.TotalMigrations)

	err = mig.RefuseDirtyRevision(ctx)
	if err == nil {
		return status, nil
	}
	dirty, ok := errors.AsType[*migrator.DirtyMigrationError](err)
	if !ok {
		return nil, fmt.Errorf("error reading the migration revisions: %w", err)
	}
	return nil, fmt.Errorf("error running down migrations: %w\n%s", err, dirtyhint.Recovery(dirtyhint.Revision{
		Revision:        &dirty.Revision,
		OwnTransactions: mig.RevisionBodyOpensOwnTransactions(dirty.Revision),
		FileStatements:  dirtyhint.FileStatements(mig, dirty.Revision),
		CommittedPart:   mig.RevisionMayHaveCommittedPart(dirty.Revision),
		NativeFormat:    mig.RevisionBodyFormat(dirty.Revision),
		Selection:       selection,
		Surface:         clisurface.From(ctx),
	}))
}

// finishDownAtOrBelowTarget answers the run whose database is already at or
// below the version it was asked for, and returns its report.
//
// It verifies applied checksums first. The rollback path does that before it
// rolls anything back, and this is the branch that never reaches it, so an
// applied migration whose file no longer accounts for its recorded checksum
// would otherwise leave here reported as success (stokaro/ptah#3438). The
// question goes to the migrator rather than to a second reading of the status,
// so both branches refuse on the same rule.
//
// The report says nothing of its own on a lock lost or not released: the run
// sent no statement, so the document the command writes for an error before
// the run is the true one, though it leaves out the status this run read. The
// no-op observation is not recorded for that run either.
func finishDownAtOrBelowTarget(ctx context.Context, in downNoopInputs) (downReport, error) {
	if _, err := in.migrator.VerifyAppliedChecksums(ctx); err != nil &&
		!in.migrator.AppliesOverMissingMigration(err) {
		return nil, err
	}
	return func(ctx context.Context, runErr error) error {
		if runErr != nil {
			return runErr
		}
		observeNoopDown(in.runtime, in.migrator, in.dialect, in.status.CurrentVersion, in.targetVersion)
		in.emit.Printf("✅ Database is already at or below target version %s!\n", in.migrator.VersionLabel(in.targetVersion))
		return in.document.Write(ctx, migrator.RunEvidence{Plan: &migrator.MigrationPlan{}, After: in.status, DryRun: in.dryRun})
	}, nil
}

func observeNoopDown(runtime *cliobs.Runtime, mig *migrator.Migrator, dialect string, currentVersion, targetVersion int64) {
	cliobs.ObserveNoopMigration(context.Background(), runtime.Observer(), "ptah.migrate.down",
		migrator.ObservationAttribute{Key: "db.system", Value: dialect},
		migrator.ObservationAttribute{Key: "migration.direction", Value: "down"},
		mig.VersionAttribute("migration.current_version", currentVersion),
		mig.VersionAttribute("migration.target_version", currentVersion),
		mig.VersionAttribute("migration.requested_target_version", targetVersion),
		migrator.ObservationAttribute{Key: "migration.pending_count", Value: 0},
	)
}

type shadowVerification struct {
	targetConnection *dbschema.DatabaseConnection
	shadowDB         string
	migrationsFS     fs.FS
	currentVersion   int64
	targetVersion    int64
	dirFormat        migrationfile.DirFormat
	atlasEnv         string
	connectTimeout   time.Duration
	skipChecks       bool
	valueRounding    migrator.ValueRounding
	// providerOptions are the rollback's own, so the shadow database runs each
	// file the way the target will.
	providerOptions []migrator.FSProviderOption
	// revisionFormat is the target's revision table layout, so the shadow
	// database keeps every version the target keeps.
	revisionFormat migrator.RevisionTableFormat
	// trust is the run's trust in the replayed SQL.
	trust shadow.ReplayTrust
	// migrationsEngine is the storage engine of the revision table the replay
	// writes on the shadow database.
	migrationsEngine string
}

// verifyRollbackOnShadow replays the rollback plan on a disposable shadow
// database first, so a down file that fails or a missing down migration aborts
// before the target is touched (and before the operator is asked to confirm).
// Without --shadow-db it is a no-op, keeping the default output unchanged.
func verifyRollbackOnShadow(
	ctx context.Context,
	v shadowVerification,
	emit cliobs.Emitter,
) error {
	if v.shadowDB == "" {
		return nil
	}
	// A docker:// shadow database is provisioned here, after the no-op check
	// above, so a run with no verification to do never starts a container.
	shadowDB, releaseShadow, err := dbcli.ResolveShadowDB(ctx, v.shadowDB)
	if err != nil {
		return err
	}
	defer releaseShadow()

	err = shadow.VerifyRollback(ctx, shadow.RollbackVerifyOptions{
		TargetConnection:  v.targetConnection,
		ShadowDatabaseURL: shadowDB,
		MigrationsFS:      v.migrationsFS,
		CurrentVersion:    v.currentVersion,
		TargetVersion:     v.targetVersion,
		ProviderOptions: append([]migrator.FSProviderOption{
			migrator.WithMigrationDirFormat(v.dirFormat),
			migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: v.atlasEnv}),
		}, v.providerOptions...),
		RevisionTableFormat: v.revisionFormat,
		ConnectTimeout:      v.connectTimeout,
		SkipChecks:          v.skipChecks,
		ValueRounding:       v.valueRounding,
		Trust:               v.trust,
		MigrationsEngine:    v.migrationsEngine,
	})
	if err != nil {
		return err
	}
	emit.Println("✅ Rollback plan verified on shadow database")
	emit.Println()
	return nil
}

func startObservability(cmd *cobra.Command, opts *options) (*cliobs.Runtime, error) {
	runtime, err := cliobs.Start(context.WithoutCancel(cmd.Context()), cliobs.Options{
		Command:     "migrations.down",
		LogFormat:   opts.logFormat,
		LogLevel:    opts.logLevel,
		MetricsAddr: opts.metricsAddr,
		LogWriter:   cliobs.OutputMode{LogFormat: opts.logFormat, JSONDocument: opts.jsonOutput}.LogWriter(cmd.OutOrStdout(), cmd.ErrOrStderr()),
	})
	if err != nil {
		return nil, err
	}
	runtime.ShareWithRun(cmd.Context())
	return runtime, nil
}

// rollbackSpan is what a rollback covers, in the versions a person names:
// [migrator.Migrator.VersionLabel] of the current version, the target and
// each migration it rolls back.
type rollbackSpan struct {
	current, target string
	rolled          []string
}

// confirmRollbackPrompt routes the confirmation prompt to stdout, or to stderr
// under JSON log format where stdout carries structured output.
func confirmRollbackPrompt(cmd *cobra.Command, opts *options, span rollbackSpan) (bool, error) {
	promptWriter := cmd.OutOrStdout()
	if flagvalue.Is(opts.logFormat, "json") || opts.jsonOutput {
		promptWriter = cmd.ErrOrStderr()
	}
	return confirmRollback(opts, promptWriter, cmd.InOrStdin(), span)
}

func confirmRollback(opts *options, prompt io.Writer, input io.Reader, span rollbackSpan) (bool, error) {
	if !rollbackPrompts(opts) {
		return true, nil
	}

	fmt.Fprintln(prompt, "⚠️  WARNING: Rolling back migrations can result in data loss!")
	fmt.Fprintf(prompt, "This will roll back the database from version %s to version %s.\n", span.current, span.target)
	if len(span.rolled) > 0 {
		fmt.Fprintf(prompt, "The following %d migration(s) will be rolled back: %v\n", len(span.rolled), span.rolled)
	}
	fmt.Fprint(prompt, "Are you sure you want to continue? Type 'YES' to confirm: ")

	var confirmation string
	if _, err := fmt.Fscan(input, &confirmation); err != nil {
		return false, fmt.Errorf("read rollback confirmation: %w", err)
	}

	if confirmation != "YES" {
		fmt.Fprintln(prompt, "Migration rollback canceled.")
		return false, nil
	}
	fmt.Fprintln(prompt)
	return true, nil
}

func shutdownObservability(runtime *cliobs.Runtime) {
	ctx, cancel := context.WithTimeout(context.Background(), cliobs.ShutdownTimeout)
	defer cancel()
	if err := runtime.Shutdown(ctx); err != nil {
		runtime.Logger().Warn("failed to shut down observability", "error", err)
	}
}

// downTagResolution carries what resolving --to-tag needs.
type downTagResolution struct {
	toTag            string
	conn             *dbschema.DatabaseConnection
	migrationsFS     fs.FS
	dirFormat        migrationfile.DirFormat
	migrationsSchema string
	migrationsTable  string
	migrationsEngine string
	revisionFormat   migrator.RevisionTableFormat
}

// hintReading is how the command built its migrator, for the commands a
// rollback hint names.
func (r downTagResolution) hintReading() dirtyhint.Reading {
	return dirtyhint.Reading{
		Dir:            r.migrationsFS,
		DirFormat:      r.dirFormat,
		RevisionFormat: r.revisionFormat,
		Schema:         r.migrationsSchema,
		Table:          r.migrationsTable,
	}
}

// resolveDownTag turns --to-tag into the version the rollback stops at.
//
// Passing --target as well is refused rather than resolved by precedence: both
// name where to stop, and silently preferring one would roll back to a version
// the operator did not choose.
func resolveDownTag(cmd *cobra.Command, emit cliobs.Emitter, r downTagResolution) (int64, error) {
	if cmd.Flags().Changed(targetFlag) {
		return 0, fmt.Errorf("--%s and --%s both name where to stop; pass one",
			targetFlag, toTagFlag)
	}
	resolver, err := migrator.NewFSMigrator(r.conn, r.migrationsFS,
		migrator.WithMigrationDirFormat(r.dirFormat))
	if err != nil {
		return 0, fmt.Errorf("error registering migrations: %w", err)
	}
	resolver = resolver.
		WithMigrationsTable(r.migrationsSchema, r.migrationsTable).
		WithMigrationsEngine(r.migrationsEngine).
		WithRevisionTableFormat(r.revisionFormat)
	version, err := resolver.ResolveMigrationTag(cmd.Context(), r.toTag)
	if err != nil {
		return 0, err
	}
	emit.Printf("Target tag: %s\n", r.toTag)
	return version, nil
}

// downBanner is what the run reports about itself before it starts.
type downBanner struct {
	dryRun        bool
	dbURL         string
	dialect       string
	migrationsDir string
	dirFormat     migrationfile.DirFormat
	// lockName is the migration lock the operator chose, and is reported only
	// then: the default is the lock a run takes without being asked.
	lockName migratelock.Name
}

func writeDownBanner(emit cliobs.Emitter, b downBanner) {
	if b.dryRun {
		emit.Println("=== DRY RUN MODE ===")
		emit.Println("No actual changes will be made to the database")
		emit.Println()
	}
	emit.Println("=== MIGRATE DOWN ===")
	emit.Printf("Database: %s\n", dburldisplay.Format(b.dbURL))
	emit.Printf("Dialect: %s\n", b.dialect)
	emit.Printf("Migrations directory: %s\n", b.migrationsDir)
	emit.Printf("Migration directory format: %s\n", b.dirFormat)
	if b.lockName.Explicit() {
		emit.Printf("Migration lock: %s\n", b.lockName.Value)
	}
}

// downOnlineDDLInterceptor builds the statement interceptor for a rollback and
// reports the routing it will do.
//
// Online-DDL routing works for down migrations too: a rollback ALTER on a large
// table is just as lock-heavy as the forward one.
func downOnlineDDLInterceptor(
	emit cliobs.Emitter,
	projectCfg projectconfig.Config,
	dryRun bool,
) *onlineddl.Executor {
	cfg := projectCfg.OnlineDDL
	if cfg.Enabled() {
		emit.Printf("Online DDL: tool=%s threshold_rows=%d\n", cfg.Tool, cfg.ThresholdRows)
	}
	return onlineddl.New(cfg).WithDryRun(dryRun)
}

// dynamicRollback carries what a --plan rollback needs.
type dynamicRollback struct {
	runtime engine.SchemaRuntime
	// ignoredExtensions are the extensions the derived plan leaves alone.
	ignoredExtensions []string
	// projectPolicy is the project file's diff policy, of which the plan reads
	// the settings its schema.mode block leaves undecided.
	projectPolicy atlasschema.DiffPolicy
	// migrationsEngine is the storage engine of the revision table the dev
	// database's replay writes.
	migrationsEngine string
	conn             *dbschema.DatabaseConnection
	devURL           string
	migrationsFS     fs.FS
	targetVersion    int64
	// targetLabel names targetVersion as [migrator.Migrator.VersionLabel] does.
	targetLabel    string
	dirFormat      migrationfile.DirFormat
	atlasEnv       string
	connectTimeout time.Duration
	dryRun         bool
	// revisionsTable names the revision table this run was configured with,
	// which the comparison leaves out.
	revisionsTable string
	// revisionsSchema is the schema that table is in, or empty for the
	// connection's own.
	revisionsSchema string
	// revisionFormat is the target's revision table layout, which the dev
	// database's replay records its history in.
	revisionFormat migrator.RevisionTableFormat
	// exclude is the project's exclude list: the objects the derived plan
	// leaves alone, as `schema apply` leaves them. excludeSources names where
	// each selector was written.
	exclude        []string
	excludeSources atlasfilter.ExcludeSources
	// allowUnmatchedExclude turns the refusal of a selector that matched
	// nothing into a warning.
	allowUnmatchedExclude bool
	// valueRounding is how the run treats a derived column type change that
	// rounds or cuts a value or removes a time zone, as it treats
	// the checks of those kinds in a down file.
	valueRounding migrator.ValueRounding
	// derivedPlan is the plan deriveRollback derived before the prompt: the
	// statements the rollback runs, and the column type changes whose rows it
	// reads again right before they run.
	derivedPlan shadow.DynamicRollbackPlan
	// derivedFor is the versions above the target the plan was derived for.
	// The rollback runs only while they are still the applied ones.
	derivedFor []int64
	// providerOptions are the rollback's own. The target schema is built on
	// the dev database by running the up files, and a runner that leaves a
	// file its own transactions runs them that way there too.
	providerOptions []migrator.FSProviderOption
}

// planRollback derives the rollback a --plan run applies, and nothing for a
// run that applies the down files. It runs before the prompt, as `schema
// apply` plans before it asks: the operator approves the statements that run,
// and a plan the run refuses is refused before anyone is asked to approve it.
func planRollback(
	cmd *cobra.Command,
	projectCfg projectconfig.Config,
	resolved options,
	r dynamicRollback,
	emit cliobs.Emitter,
) (shadow.DynamicRollbackPlan, error) {
	if !resolved.plan {
		return shadow.DynamicRollbackPlan{}, nil
	}
	// A derived rollback plans no change for the extensions ignore_extensions
	// names.
	ignored, err := dbcli.EffectiveIgnoredExtensions(cmd, projectCfg)
	if err != nil {
		return shadow.DynamicRollbackPlan{}, err
	}
	r.ignoredExtensions = ignored
	r.projectPolicy = atlasschema.ProjectDiffPolicy(projectCfg)
	return deriveRollback(cmd, r, emit)
}

// deriveRollback plans the rollback --plan applies, from the schema
// difference instead of the down bodies the directory carries, and prints it.
//
// It runs before the confirmation prompt. The dev database is released once
// the plan is read, since nothing after the prompt needs it, so a declined
// prompt still costs the replay that built the target schema there.
func deriveRollback(cmd *cobra.Command, r dynamicRollback, emit cliobs.Emitter) (shadow.DynamicRollbackPlan, error) {
	if strings.TrimSpace(r.devURL) == "" {
		return shadow.DynamicRollbackPlan{}, fmt.Errorf("--%s requires --%s: the schema at version %s has to be built somewhere "+
			"before it can be compared against the live database",
			planFlag, shadowDBFlag, r.targetLabel)
	}
	devURL, releaseDev, err := dbcli.ResolveShadowDB(cmd.Context(), r.devURL)
	if err != nil {
		return shadow.DynamicRollbackPlan{}, err
	}
	defer releaseDev()

	ctx := schemacompare.WithIgnoredExtensions(readscope.LeaveOutWithSetting(cmd.Context(), dbcli.ProjectFile), r.ignoredExtensions)
	ctx = schemacompare.WithProjectDiffPolicy(ctx, r.projectPolicy)
	plan, err := shadow.PlanDynamicRollback(ctx, shadow.DynamicRollbackOptions{
		Runtime:           r.runtime,
		TargetConnection:  r.conn,
		ShadowDatabaseURL: devURL,
		MigrationsFS:      r.migrationsFS,
		TargetVersion:     r.targetVersion,
		ProviderOptions: append([]migrator.FSProviderOption{
			migrator.WithMigrationDirFormat(r.dirFormat),
			migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: r.atlasEnv}),
		}, r.providerOptions...),
		RevisionTableFormat: r.revisionFormat,
		ConnectTimeout:      r.connectTimeout,
		MetadataTables:      revisiontable.Configured(string(r.revisionFormat), r.revisionsTable),
		MetadataSchema:      r.revisionsSchema,
		Exclude:             r.exclude,
		ExcludeSources:      r.excludeSources,
		// The derived plan executes, as the plan of `schema apply` does, so a
		// selector that protects nothing is refused before any statement runs.
		RefuseUnmatchedExclude: !r.allowUnmatchedExclude,
		Diagnostics:            cmd.ErrOrStderr(),
		Trust:                  dbcli.ShadowReplayTrust(cmd.Context()),
		MigrationsEngine:       r.migrationsEngine,
		// A narrowing back over a widening is read as the checks of a down
		// file are, and the same request waives it.
		ValueRounding: r.valueRounding,
	})
	if err != nil {
		// The refusal is worded as `schema apply` words it, naming the
		// command the operator typed. A failure the planning reported beside
		// it, such as a dev database it could not empty, stays in the error.
		return shadow.DynamicRollbackPlan{}, atlasschema.UnmatchedExcludeRefusal(typedCommand(cmd)+" --"+planFlag, err)
	}

	emit.Printf("Derived rollback plan: %d statements\n", len(plan.Statements))
	for _, statement := range plan.Statements {
		emit.Printf("  %s\n", statement)
	}
	emit.Println()
	return plan, nil
}

// runDynamicRollback applies the plan [deriveRollback] derived, instead of
// running the down bodies the directory carries.
//
// The plan was derived before the prompt, with no lock held, so another runner
// may have applied or rolled back a migration while the operator read it. The
// migrator takes the migration lock, reads the applied migrations again, and
// refuses before any statement runs when they are not the ones the plan was
// derived for: the statements the operator approved describe a database that
// is no longer there. The lock is held from that reading until the revision
// boundary has moved, and never across the prompt, where it would keep every
// other runner waiting on a person.
//
// The revision boundary moves through the path `migrations set` uses, so a
// derived rollback leaves the bookkeeping in the state a file-based one would:
// the rows above the target are removed, and nothing below is disturbed. Doing
// it after the statements, not before, means a plan that fails partway leaves
// revisions that still describe a database ahead of the target -- which is the
// honest reading of what happened, and what `migrations repair` expects.
func runDynamicRollback(cmd *cobra.Command, r rollbackExecution) error {
	if r.dryRun {
		return nil
	}
	err := r.migrator.MigrateDownDerived(cmd.Context(), migrator.DerivedRollback{
		TargetVersion: r.targetVersion,
		Versions:      r.derivedFor,
		// The apply runs under the migration lock, after the applied
		// migrations were read again. Apply reads the rows of each column it
		// narrows again right before the conversion, under the engine's table
		// lock: the planning found no value it would change, and a row written
		// while the prompt waited can hold one.
		Apply: func(ctx context.Context) error {
			return r.derivedPlan.Apply(ctx, r.conn)
		},
	}, r.preflightHook)
	if _, stale := errors.AsType[*migrator.StaleDerivedRollbackError](err); stale {
		return fmt.Errorf("%w. Run %s --%s again to derive the rollback from the database as it is now",
			err, typedCommand(cmd), planFlag)
	}
	return err
}

// rollbackExecution is everything either rollback strategy needs.
type rollbackExecution struct {
	plan          bool
	migrator      *migrator.Migrator
	preflightHook migrator.PreMigrationHook
	dynamicRollback
}

// executeRollback picks between running the authored down bodies and deriving
// the rollback from the schema difference.
//
// The choice lives here rather than inline so the two strategies read as
// alternatives. They are not variations on one path: one runs SQL a person
// wrote and reviewed, the other runs SQL inferred from structure minutes ago.
func executeRollback(cmd *cobra.Command, r rollbackExecution) error {
	if r.plan {
		return runDynamicRollback(cmd, r)
	}
	// The rollback watches the command's context, which an interrupt cancels.
	// A down body that kept executing after the signal would commit a
	// destructive change behind a status that says it was stopped.
	return r.migrator.MigrateDownToWithPreflight(
		cmd.Context(), r.targetVersion, r.preflightHook)
}

// rollbackInputs are the resolved values a rollback strategy reads, gathered so
// the command body does not have to spell one struct inside another.
type rollbackInputs struct {
	migrationsFS     fs.FS
	targetVersion    int64
	targetLabel      string
	dirFormat        migrationfile.DirFormat
	atlasEnv         string
	connectTimeout   time.Duration
	migrationsTable  string
	migrationsSchema string
	providerOptions  []migrator.FSProviderOption
	revisionFormat   migrator.RevisionTableFormat
}

func buildRollbackExecution(r rollbackRun, hook migrator.PreMigrationHook) rollbackExecution {
	rollback := newDynamicRollback(r.resolved, r.opts, r.conn, r.inputs)
	rollback.derivedPlan = r.derived
	rollback.derivedFor = r.selected
	return rollbackExecution{
		plan:            r.resolved.plan,
		migrator:        r.migrator,
		preflightHook:   hook,
		dynamicRollback: rollback,
	}
}

// newDynamicRollback gathers what deriving a --plan rollback and applying it
// read.
func newDynamicRollback(resolved options, opts *options, conn *dbschema.DatabaseConnection, in rollbackInputs) dynamicRollback {
	return dynamicRollback{
		runtime:               resolved.featureRuntime,
		migrationsEngine:      resolved.migrationsEngine,
		conn:                  conn,
		devURL:                resolved.shadowDB,
		migrationsFS:          in.migrationsFS,
		targetVersion:         in.targetVersion,
		targetLabel:           in.targetLabel,
		dirFormat:             in.dirFormat,
		atlasEnv:              in.atlasEnv,
		connectTimeout:        in.connectTimeout,
		dryRun:                opts.dryRun,
		exclude:               resolved.planExclude,
		excludeSources:        resolved.planExcludeSources,
		allowUnmatchedExclude: resolved.allowUnmatchedExclude,
		valueRounding:         resolved.valueRounding,
		providerOptions:       in.providerOptions,
		revisionFormat:        in.revisionFormat,
		revisionsTable:        in.migrationsTable,
		revisionsSchema:       in.migrationsSchema,
	}
}

// downPreflightHook builds the hook that runs inside the migration lock, just
// before any rollback SQL does. keyed is the migrator's
// [migrator.Migrator.KeyedByPosition].
func downPreflightHook(
	cmd *cobra.Command,
	opts *options,
	runtime *cliobs.Runtime,
	conn *dbschema.DatabaseConnection,
	keyed bool,
	dbURL string,
	resolved options,
	emit cliobs.Emitter,
) migrator.PreMigrationHook {
	return dbcli.LockedMigrationPreflightHook(opts.dryRun, resolved.rollbackHooks(dbURL, conn.Info().Dialect, keyed), emit, cliobs.NewOutputWriter(humanOutput(cmd, opts), runtime, "pre-flight output"))
}

// Keep the native command and a caller that renders its own report on the
// same flag bindings, precedence rules and program permission checks.
func registerRollbackSafety(cmd *cobra.Command, opts *options) {
	flags := cmd.Flags()
	flags.StringVar(&opts.statementTimeout, statementTimeoutFlag, "", "Default per-migration statement timeout, such as 30s or 2m")
	flags.StringVar(&opts.preDownHook, preDownHookFlag, "", "Shell command to run before rolling back migrations; aborts unless it exits 0")
	flags.StringVar(&opts.pgDumpTo, pgDumpToFlag, "", "Directory where pg_dump writes a custom-format backup before rolling back migrations")
	flags.StringVar(&opts.mySQLDumpTo, mySQLDumpToFlag, "", "Directory where mysqldump writes a SQL backup before rolling back migrations")
	flags.StringVar(&opts.webhook, webhookFlag, "", "Webhook URL to POST migration metadata before rolling back migrations; must return HTTP 200")
}

func resolveRollbackSafety(cmd *cobra.Command, opts *options, projectCfg projectconfig.Config) error {
	effectiveString := func(flagName, flagValue string, field projectconfig.StringField) string {
		return dbcli.EffectiveString(cmd, flagName, flagValue, projectCfg.StringValue(field))
	}
	opts.statementTimeout = effectiveString(
		statementTimeoutFlag,
		opts.statementTimeout,
		projectconfig.StringMigrationStatementTimeout,
	)
	opts.preDownHook = effectiveString(preDownHookFlag, opts.preDownHook, projectconfig.StringMigrationPreDownHook)
	opts.preDownHookOrigin = dbcli.ConfiguredHookOrigin(cmd, preDownHookFlag, "ptah.yaml migration.pre_down_hook", projectCfg.StringValue(projectconfig.StringMigrationPreDownHook))
	opts.pgDumpTo = effectiveString(pgDumpToFlag, opts.pgDumpTo, projectconfig.StringMigrationPostgresDumpTo)
	opts.mySQLDumpTo = effectiveString(mySQLDumpToFlag, opts.mySQLDumpTo, projectconfig.StringMigrationMySQLDumpTo)
	opts.webhook = effectiveString(webhookFlag, opts.webhook, projectconfig.StringMigrationWebhook)

	if !opts.dryRun {
		return dbcli.AuthorizeConfiguredHook(cmd.Context(), opts.preDownHookOrigin)
	}
	return nil
}

func (o options) rollbackHooks(dbURL, dialect string, keyed bool) preflight.Options {
	return preflight.Options{
		Direction:          preflight.DirectionDown,
		DatabaseURL:        dbURL,
		DisplayDatabaseURL: dburldisplay.Format(dbURL),
		Dialect:            dialect,
		KeyedByPosition:    keyed,
		Command:            o.preDownHook,
		CommandOrigin:      o.preDownHookOrigin,
		PostgresDumpDir:    o.pgDumpTo,
		MySQLDumpDir:       o.mySQLDumpTo,
		WebhookURL:         o.webhook,
	}
}

// RollbackSafety carries the same preflight actions and statement timeout
// for a rollback whose caller owns the report.
type RollbackSafety struct {
	Timeouts migrationfile.Timeouts
	opts     options
}

// ResolveRollbackSafety reads the native rollback settings that have no flag
// on the reporting surface. The caller owns the advisory lock timeout.
func ResolveRollbackSafety(ctx context.Context, prefix string, cfg projectconfig.Config, dryRun bool) (RollbackSafety, error) {
	cmd := &cobra.Command{}
	cmd.SetContext(ctx)
	safety := RollbackSafety{opts: options{dryRun: dryRun}}
	registerRollbackSafety(cmd, &safety.opts)
	if err := cmdflags.InitializeEnv(prefix, cmd); err != nil {
		return RollbackSafety{}, err
	}
	if err := resolveRollbackSafety(cmd, &safety.opts, cfg); err != nil {
		return RollbackSafety{}, err
	}
	timeouts, err := migrateflags.ParseMigrationTimeouts("", safety.opts.statementTimeout)
	if err != nil {
		return RollbackSafety{}, err
	}
	safety.Timeouts = timeouts
	return safety, nil
}

// Hook keeps diagnostics and hook output off the report stream.
func (s RollbackSafety) Hook(dbURL, dialect string, out io.Writer) func(bool) migrator.PreMigrationHook {
	return func(keyed bool) migrator.PreMigrationHook {
		return dbcli.LockedMigrationPreflightHook(s.opts.dryRun, s.opts.rollbackHooks(dbURL, dialect, keyed), cliobs.NewEmitter(out, nil), out)
	}
}
