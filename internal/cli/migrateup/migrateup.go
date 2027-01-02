// Package migrateup implements "ptah migrations up", which applies pending
// migrations to a live database with optional lint checks, apply limits, and
// online-DDL configuration.
package migrateup

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/lintext"
	"ptah.run/core/platform"
	"ptah.run/dbschema"
	"ptah.run/internal/cli/cliobs"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/cli/internal/migratelock"
	"ptah.run/internal/cli/internal/migraterun"
	"ptah.run/internal/cli/internal/migratetimeout"
	"ptah.run/internal/cli/internal/migrationsource"
	"ptah.run/internal/cli/internal/valuerounding"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/deploymentreport"
	"ptah.run/internal/driftgate"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/lintbaseline"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/migrationlintgate"
	"ptah.run/internal/onlineddl"
	"ptah.run/internal/preflight"
	"ptah.run/internal/readscope"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

const (
	dbURLFlag                = "db-url"
	migrationsFlag           = "migrations-dir"
	dryRunFlag               = "dry-run"
	verboseFlag              = "verbose"
	verifySumFlag            = "verify-sum"
	dirFormatFlag            = "dir-format"
	atlasEnvFlag             = "atlas-env"
	execOrderFlag            = "exec-order"
	txModeFlag               = "tx-mode"
	migrationLockTimeoutFlag = "migration-lock-timeout"
	lockTimeoutFlag          = "lock-timeout"
	statementTimeoutFlag     = "statement-timeout"
	allowDestructiveFlag     = "allow-destructive"
	allowDirtyFlag           = "allow-dirty"
	limitFlag                = "limit"
	toVersionFlag            = "to-version"
	skipChecksFlag           = "skip-checks"
	preUpHookFlag            = "pre-up-hook"
	pgDumpToFlag             = "pg-dump-to"
	mySQLDumpToFlag          = "mysqldump-to"
	webhookFlag              = "webhook"
	plainHTTPFlag            = "plain-http"
	skipReportFlag           = "skip-report"
	deploymentLabelFlag      = "deployment-label"
	jsonFlag                 = "json"
	expectSequenceFlag       = "expect-sequence"
)

// applyEveryPending is what leaving --limit and --to-version out does, in the
// words the refusal of their empty variables prints.
const applyEveryPending = "apply every pending migration"

type options struct {
	dbURL                string
	migrationsDir        string
	dryRun               bool
	verbose              bool
	verifySum            bool
	dirFormat            string
	atlasEnv             string
	execOrder            string
	txMode               string
	runner               string
	migrationLockTimeout string
	migrationLockName    string
	lockTimeout          string
	statementTimeout     string
	allowDestructive     bool
	allowDirty           bool
	limit                uint64
	toVersion            string
	skipChecks           bool
	allowValueRounding   bool
	preUpHook            string
	preUpHookOrigin      string
	pgDumpTo             string
	mySQLDumpTo          string
	webhook              string
	plainHTTP            bool
	skipReport           bool
	deploymentLabel      string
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
	jsonOutput           bool
	serverDetails        bool
	expectSequence       string
	checkDrift           bool
	shadowDB             string
	replay               dbcli.ReplayFlags
	driftExclude         []string
	// driftDeclared is the drift check the selected atlas.hcl env declares,
	// which runs when --check-drift was not given; see
	// [resolveDriftRequest].
	driftDeclared *projectconfig.PreApplyDrift
	// driftOnDrift is what a check that did not come back clean does to the
	// run: --check-drift refuses, a declared check says in `on_error`.
	driftOnDrift driftgate.OnDrift
	// resolvedRunner is what runner names once ptah.yaml is merged under it.
	resolvedRunner migrateflags.Runner
	// lockName is the migration lock name the run selected, once the flag, its
	// environment variable and ptah.yaml are merged and a blank choice is
	// refused.
	lockName migratelock.Name
}

type parsedMigrationSettings struct {
	dirFormat            migrationfile.DirFormat
	revisionFormat       migrator.RevisionTableFormat
	execOrder            migrator.ExecOrder
	txMode               migrator.MigrationTxMode
	migrationLockTimeout time.Duration
	lockName             migratelock.Name
	connectTimeout       time.Duration
	// runner is the tool the directory is written for; under golang-migrate
	// each file runs the transactions it opens itself.
	runner migrateflags.Runner
}

type deploymentReportPublication struct {
	source     *migrationsource.OCI
	dialect    string
	before     *migrator.MigrationStatus
	after      *migrator.MigrationStatus
	startedAt  time.Time
	finishedAt time.Time
	dryRun     bool
	skip       bool
	// label is the operator's name for where the migrations ran, empty when
	// none was given.
	label string
	// keyed is the migrator's [migrator.Migrator.KeyedByPosition].
	keyed bool
}

// This command has no adoption gate, and that is a decision rather than an
// omission. stokaro/ptah#1253 asked whether it should refuse a database that
// already holds objects this history never created -- the refusal
// `ptah-compat migrate apply` grew in stokaro/ptah#1252 -- and the answer
// recorded here is no.
//
// Three reasons, in the order they bind:
//
//   - There is no oracle. Every operand of the compatibility gate was pinned by
//     running the pinned community binary. A native gate would be pinned by
//     taste, and its blast radius is every existing user deploying into a
//     pre-existing schema. Pre-v1 permits the break; permission is not a
//     reason to take it.
//   - The opt-out has no name left. --allow-dirty already means something else
//     here (see registerFlags), and a second dirty-shaped flag on the surface
//     that already has one is the confusion the gate was meant to prevent.
//   - Native already has the better answer, and it is a verb rather than a
//     flag: `ptah migrations baseline --version/--force/--shadow-db` adopts an
//     existing database and can verify the adoption against a shadow. A gate
//     would exist mostly to point at it.
//
// What would reverse this: evidence about what native users actually do today.
// If deploying into a pre-existing schema turns out to be rare and accidental
// rather than a deliberate workflow, the refusal becomes cheap and the argument
// above loses its first and strongest leg. That measurement is not something
// this repository can take from inside itself.
//
// Until then the failure stands as it is: the first object that already exists
// stops the run, and `ptah migrations repair` or `ptah migrations baseline`
// takes it from there.
func NewMigrateUpCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "up",
		Short: "Run pending migrations up to the latest version",
		Long: `Run all pending database migrations up to the latest version.

This command applies all migrations that haven't been applied yet, bringing
the database schema up to the latest version defined in the migration files.

By default, each migration file is run in its own transaction unless the file
explicitly opts out with -- +ptah no_transaction. Use --tx-mode=all to wrap the
whole pending up batch in one transaction on supported dialects, or
--tx-mode=none to run without migration transaction wrapping.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			document := &migraterun.Document{
				Enabled:       opts.jsonOutput,
				Out:           cmd.OutOrStdout(),
				Command:       Command,
				Direction:     migrator.MigrationDirectionUp,
				ServerDetails: migraterun.NewServerDetails(cmd.Context(), opts.serverDetails),
			}
			if err := opts.replay.Attach(cmd); err != nil {
				return document.FailBeforeRun(cmd.Context(), err, opts.dryRun)
			}
			if err := migrateUpCommand(cmd, &opts, document); err != nil {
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
	flags.StringVar(&opts.migrationsDir, migrationsFlag, "", "Local directory, or an oci://, ecr://, s3://, gs:// or azureblob:// reference containing migration files (required)")
	flags.BoolVar(&opts.dryRun, dryRunFlag, false, "Show what migrations would be applied without actually running them")
	flags.BoolVar(&opts.verbose, verboseFlag, false, "Enable verbose output")
	flags.BoolVar(
		&opts.verifySum,
		verifySumFlag,
		false,
		migrationsource.VerifySumUsage(
			"Require a sum file: a missing ptah.sum or atlas.sum is an error "+
				"(hashed directories always verify before applying)",
		),
	)
	flags.StringVar(&opts.dirFormat, dirFormatFlag, string(migrationfile.DirFormatAuto), "Migration directory format: auto, ptah, or atlas")
	flags.StringVar(&opts.atlasEnv, atlasEnvFlag, "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	flags.StringVar(&opts.execOrder, execOrderFlag, string(migrator.ExecOrderLinear), "Execution order policy for pending migrations below the current version: linear, linear-skip, or non-linear")
	flags.StringVar(&opts.txMode, txModeFlag, string(migrator.MigrationTxModeFile), "Transaction mode for pending migrations: file, all, or none")
	dbcli.RegisterRunnerFlag(flags, &opts.runner)
	flags.StringVar(&opts.migrationLockTimeout, migrationLockTimeoutFlag, "", "Timeout for acquiring the session-level migration advisory lock, such as 10s or 2m; "+
		"refused against a dialect that takes no such lock")
	migratelock.RegisterNameFlag(flags, &opts.migrationLockName)
	flags.StringVar(&opts.lockTimeout, lockTimeoutFlag, "", "Default per-migration lock timeout, such as 3s or 500ms")
	flags.StringVar(&opts.statementTimeout, statementTimeoutFlag, "", "Default per-migration statement timeout, such as 30s or 2m")
	flags.BoolVar(&opts.allowDestructive, allowDestructiveFlag, false, "Allow pending migrations that contain destructive statements")
	// --allow-dirty is one spelling with two meanings across Ptah's two
	// surfaces, and the collision is permanent: `ptah-compat migrate apply`
	// registers the flag Atlas registers, and this command registers the one
	// Ptah has always had.
	//
	//	native  (here)                  a REVISION ROW is dirty -- a migration
	//	                                body failed part-way. This asks for a
	//	                                verified retry of that body.
	//	compat  (internal/cli/atlas/migrate_apply.go)
	//	                                the SCHEMA is not empty -- the database
	//	                                already holds objects this history did
	//	                                not create. This says "adopt it anyway".
	//
	// Measured against the pinned community binary: its --allow-dirty releases
	// no dirty-revision guard at all. So the two flags share a spelling and
	// share no meaning, and neither can be expressed in terms of the other. An
	// operator reaching here for the documented recovery is not also opting out
	// of anything about adoption -- see stokaro/ptah#1253 for why this surface
	// grew no adoption gate that would have made them one flag.
	flags.BoolVar(
		&opts.allowDirty,
		allowDirtyFlag,
		false,
		"Request a verified retry of a dirty migration; only an unchanged committed source prefix is skipped",
	)
	flags.StringVar(
		&opts.expectSequence,
		expectSequenceFlag,
		"",
		"Path to a JSON file naming the ordered migrations this run must select under the migration lock; "+
			"any other selection is refused before the schema or the revision table changes",
	)
	flags.BoolVar(
		&opts.checkDrift,
		checkDriftFlag,
		false,
		"Before any pending migration, replay the applied history on --"+shadowDBFlag+" under the migration lock "+
			"and refuse to run if the database schema differs from it; an atlas.hcl env's "+
			"check \"migrate_apply\" drift block turns it on, and a value set here wins over the block",
	)
	flags.StringVar(
		&opts.shadowDB,
		shadowDBFlag,
		"",
		"Disposable database the applied history is replayed on for --"+checkDriftFlag+"; it must be empty and "+
			"distinct from the target, and it is emptied again afterwards",
	)
	dbcli.RegisterShadowReplayFlags(flags, &opts.replay)
	flags.StringArrayVar(
		&opts.driftExclude,
		driftExcludeFlag,
		nil,
		"Schema objects --"+checkDriftFlag+" leaves out of the comparison, as \"schema diff --exclude\" selects them",
	)
	flags.Uint64Var(&opts.limit, limitFlag, 0, "Apply only the first N pending migrations (0 applies all)")
	// A string rather than an int64: a migration version is written the way the
	// file name writes it, and a zero-padded 0000000002 has to reach the same
	// migration as 2. A separate empty state is what keeps the bound apart from
	// the migrator's zero, which means latest.
	flags.StringVar(
		&opts.toVersion,
		toVersionFlag,
		"",
		"Apply pending migrations up to and including this version; a version the directory does not "+
			"carry, or one the database has already passed, is refused (empty applies all)",
	)
	// Read as unset, an empty variable applies every pending migration. A stop
	// typed beside it decides the run, so there the empty value is unset; a
	// typed --limit 0 or --to-version '' names no stop.
	dbcli.RefuseEmptyStopEnv(flags, limitFlag, applyEveryPending, toVersionFlag)
	dbcli.RefuseEmptyStopEnv(flags, toVersionFlag, applyEveryPending, limitFlag)
	flags.BoolVar(&opts.skipChecks, skipChecksFlag, false, "Emergency bypass: skip pre-migration assertion checks (+ptah check directives and Atlas txtar checks.sql)")
	valuerounding.RegisterApply(cmd, &opts.allowValueRounding)
	flags.StringVar(&opts.preUpHook, preUpHookFlag, "", "Shell command to run before applying pending migrations; aborts unless it exits 0")
	flags.StringVar(&opts.pgDumpTo, pgDumpToFlag, "", "Directory where pg_dump writes a custom-format backup before applying migrations")
	flags.StringVar(&opts.mySQLDumpTo, mySQLDumpToFlag, "", "Directory where mysqldump writes a SQL backup before applying migrations")
	flags.StringVar(&opts.webhook, webhookFlag, "", "Webhook URL to POST migration metadata before applying migrations; must return HTTP 200")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	flags.BoolVar(&opts.skipReport, skipReportFlag, false, "Do not attach a deployment report after applying an OCI migration artifact")
	flags.StringVar(&opts.deploymentLabel, deploymentLabelFlag, "",
		"Name for where the migrations run, such as prod, recorded in the deployment report and as an annotation of it: "+
			"a lowercase letter and up to 31 lowercase letters, digits, hyphens or underscores")
	flags.BoolVar(&opts.jsonOutput, jsonFlag, false, "Print the run's evidence as one JSON document, on success and on failure")
	migraterun.RegisterServerDetailsFlag(flags, &opts.serverDetails)
	flags.StringVar(&opts.logFormat, cliobs.LogFormatFlagName, "text", "Log format: text or json")
	flags.StringVar(&opts.logLevel, cliobs.LogLevelFlagName, "info", "Log level: debug, info, warn, or error")
	flags.StringVar(&opts.metricsAddr, cliobs.MetricsAddrFlagName, "", "Address for the Prometheus /metrics endpoint, such as :9090")
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterConfigFlag(flags, &opts.configPath)
	dbcli.RegisterEnvFlag(flags, &opts.envName)
	dbcli.RegisterMigrationsSchemaFlag(flags, &opts.migrationsSchema)
	dbcli.RegisterMigrationsTableFlag(flags, &opts.migrationsTable)
	dbcli.RegisterMigrationsEngineFlag(flags, &opts.migrationsEngine)
	dbcli.RegisterActorFlag(flags, &opts.actor, "migration log")
	dbcli.RegisterActorOriginFlag(flags, &opts.actorOrigin, "migration log")
	dbcli.RegisterRunReferenceFlag(flags, &opts.runReference, "migration log")
	dbcli.RegisterRevisionTableFormatFlag(flags, &opts.revisionTableFormat)
}

// gatePolicy is policy for the apply these settings describe. The gate judges
// transaction control the way the run applies the files, reads the directory
// in the format the run reads it in, which decides what a repeatable migration
// is, and judges versions for the revision table the run records them in.
func (s parsedMigrationSettings) gatePolicy(policy migrationlintgate.Policy) migrationlintgate.Policy {
	policy = policy.WithTransactionOwner(s.runner.TransactionOwner()).WithDirFormat(s.dirFormat)
	if s.revisionFormat == migrator.RevisionTableFormatAtlas {
		policy = policy.WithAtlasRevisionTable()
	}
	return policy
}

// parseMigrationSettings reads the settings opts carries, resolved against the
// project config, into the migrator's types.
func parseMigrationSettings(opts options) (parsedMigrationSettings, error) {
	dirFormat, err := migrationfile.ParseDirFormat(opts.dirFormat)
	if err != nil {
		return parsedMigrationSettings{}, err
	}
	revisionFormat, err := migrateflags.ParseRevisionTableFormat(opts.revisionTableFormat)
	if err != nil {
		return parsedMigrationSettings{}, err
	}
	execOrder, err := migrateflags.ParseExecOrder(opts.execOrder)
	if err != nil {
		return parsedMigrationSettings{}, err
	}
	txMode, err := migrateflags.ParseMigrationTxMode(opts.txMode)
	if err != nil {
		return parsedMigrationSettings{}, err
	}
	migrationLockTimeout, err := migrateflags.ParseMigrationLockTimeout(opts.migrationLockTimeout)
	if err != nil {
		return parsedMigrationSettings{}, err
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(opts.connectTimeout)
	if err != nil {
		return parsedMigrationSettings{}, err
	}
	return parsedMigrationSettings{
		dirFormat:            dirFormat,
		revisionFormat:       revisionFormat,
		execOrder:            execOrder,
		txMode:               txMode,
		migrationLockTimeout: migrationLockTimeout,
		lockName:             opts.lockName,
		connectTimeout:       connectTimeout,
		runner:               opts.resolvedRunner,
	}, nil
}

// refuseEmptyToVersion refuses a --to-version bound that names the empty
// history before the command connects. `--to-version 0` names no migration,
// and reading it as "apply everything" is the guess the bound exists to
// remove. Only the literal 0 and a negative number are refused here: 00 is the
// version string of 00_x.sql in an Atlas directory, so whether other text
// names a migration is the directory's answer, read by [resolveToVersion].
func refuseEmptyToVersion(value string) error {
	if version, err := strconv.ParseInt(value, 10, 64); err == nil && (version < 0 || value == "0") {
		return toVersionNamesNoMigration(value)
	}
	return nil
}

// refuseToVersionNoFileSpells refuses, before the command connects, a
// --to-version bound that is not a number over a directory whose every file
// carries a number. Only a file whose version is not a number, an Atlas file
// such as v1_x.sql, spells text, so no file of such a directory can carry it.
// Any other directory, and one that cannot be read here, is answered by
// [resolveToVersion] through the directory the migrator read.
func refuseToVersionNoFileSpells(fsys fs.FS, format migrationfile.DirFormat, value string) error {
	if value == "" {
		return nil
	}
	if _, err := strconv.ParseInt(value, 10, 64); err == nil {
		return nil
	}
	files, err := migrationfile.Reading{Format: format, AnyMigrationFormat: true}.Discover(fsys)
	if err != nil || slices.ContainsFunc(files, func(file migrationfile.File) bool { return file.Version <= 0 || file.Repeatable }) {
		return nil
	}
	return fmt.Errorf("invalid --%s %q: a migration version is a number", toVersionFlag, value)
}

// resolveToVersion reads the --to-version bound into the order key the
// migrator compares with, through the directory the migrator read: 2 names
// 2_x.sql, and in an Atlas directory keyed by file position that file's
// position, never the second file. An unset flag answers zero, which the
// migrator reads as "latest", and text that resolves to the empty history is
// refused rather than folded into that.
func resolveToVersion(mig *migrator.Migrator, value string) (int64, error) {
	if value == "" {
		return 0, nil
	}
	version, err := mig.ResolveVersion(value)
	if err != nil {
		return 0, fmt.Errorf("invalid --%s %q: %w", toVersionFlag, value, err)
	}
	if version <= 0 {
		return 0, toVersionNamesNoMigration(value)
	}
	return version, nil
}

func toVersionNamesNoMigration(value string) error {
	return fmt.Errorf("invalid --%s %q: a migration version is greater than zero", toVersionFlag, value)
}

// resolveProjectOptions merges the project config under the flags. The run's
// attribution, and a command hook the config supplies, are checked here,
// before the command opens the database.
func resolveProjectOptions(cmd *cobra.Command, opts options, projectCfg projectconfig.Config) (options, error) {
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
	opts.dirFormat = effectiveString(dirFormatFlag, opts.dirFormat, projectconfig.StringMigrationFormat)
	opts.atlasEnv = effectiveString(atlasEnvFlag, opts.atlasEnv, projectconfig.StringEnvName)
	opts.execOrder = effectiveString(execOrderFlag, opts.execOrder, projectconfig.StringMigrationExecOrder)
	opts.txMode = effectiveString(txModeFlag, opts.txMode, projectconfig.StringMigrationTxMode)
	opts.toVersion = effectiveString(toVersionFlag, opts.toVersion, projectconfig.StringMigrationToVersion)
	if opts.limit != 0 && opts.toVersion != "" {
		return opts, fmt.Errorf("--%s cannot be combined with a migration target version", limitFlag)
	}
	// Parsed here, before the source is resolved, so a value that names no
	// runner is refused before an OCI reference is fetched.
	runner, err := dbcli.ResolveRunner(cmd, opts.runner, projectCfg)
	if err != nil {
		return opts, err
	}
	opts.resolvedRunner = runner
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
	opts.statementTimeout = effectiveString(
		statementTimeoutFlag,
		opts.statementTimeout,
		projectconfig.StringMigrationStatementTimeout,
	)
	opts.preUpHook = effectiveString(preUpHookFlag, opts.preUpHook, projectconfig.StringMigrationPreUpHook)
	opts.preUpHookOrigin = dbcli.ConfiguredHookOrigin(cmd, preUpHookFlag, "ptah.yaml migration.pre_up_hook", projectCfg.StringValue(projectconfig.StringMigrationPreUpHook))
	opts.pgDumpTo = effectiveString(pgDumpToFlag, opts.pgDumpTo, projectconfig.StringMigrationPostgresDumpTo)
	opts.mySQLDumpTo = effectiveString(mySQLDumpToFlag, opts.mySQLDumpTo, projectconfig.StringMigrationMySQLDumpTo)
	opts.webhook = effectiveString(webhookFlag, opts.webhook, projectconfig.StringMigrationWebhook)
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
	if err := dbcli.CheckRunAttribution(opts.actor, opts.actorOrigin, opts.runReference); err != nil {
		return opts, err
	}
	if err := checkDeploymentLabel(cmd, opts); err != nil {
		return opts, err
	}
	opts = resolveDriftRequest(cmd, opts, projectCfg)
	// After the shadow database is resolved, so a project dev_url satisfies
	// --check-drift, and before the hook is authorized for a run it refuses.
	if err := validateDriftFlags(
		opts.checkDrift, migrationsource.MayStoreSchemas(cmd.Context(), opts.migrationsDir),
		cmd.Flags().Changed(shadowDBFlag), cmd.Flags().Changed(driftExcludeFlag),
		opts.replay.Typed(cmd), opts.shadowDB, opts.driftDeclared,
	); err != nil {
		return opts, err
	}
	if !opts.dryRun {
		if err := dbcli.AuthorizeConfiguredHook(cmd.Context(), opts.preUpHookOrigin); err != nil {
			return opts, err
		}
	}
	return opts, nil
}

//nolint:gocognit,gocyclo // Keep the preview and execution branches behind the same migration checks.
func migrateUpCommand(cmd *cobra.Command, opts *options, document *migraterun.Document) error {
	// --limit and --to-version select different prefixes of the pending list and
	// neither outranks the other, so the pair is refused here rather than deep
	// in the migrator, whose own refusal names an operand ("amount") that no
	// flag on this surface spells and arrives once the connection is open and
	// the migration lock taken. Both are environment-bound and both document a
	// default that applies everything, so the group is resolved on the values
	// that select a bound, wherever the operator wrote them: cobra's own
	// ValidateFlagGroups reads Changed, which an exported PTAH_LIMIT sets and a
	// typed `--limit 0` sets too.
	if err := cmdflags.ExclusiveValues(cmd.Flags(), limitFlag, toVersionFlag); err != nil {
		return err
	}
	// Read before anything connects, so a sequence that cannot be parsed is
	// refused without having taken the migration lock.
	expected, err := loadExpectedSequence(opts.expectSequence)
	if err != nil {
		return err
	}
	integrityPolicy, err := migrationintegrity.Resolve()
	if err != nil {
		return err
	}
	projectCfg, err := authorizedProject(cmd, opts.configPath)
	if err != nil {
		return err
	}
	resolvedOpts, err := resolveProjectOptions(cmd, *opts, projectCfg)
	if err != nil {
		return err
	}
	dbURL := resolvedOpts.dbURL
	migrationsDir := resolvedOpts.migrationsDir
	atlasEnv := resolvedOpts.atlasEnv
	lockTimeout := resolvedOpts.lockTimeout
	statementTimeout := resolvedOpts.statementTimeout
	migrationsSchema := resolvedOpts.migrationsSchema
	migrationsTable := resolvedOpts.migrationsTable

	runtime, err := cliobs.Start(context.WithoutCancel(cmd.Context()), cliobs.Options{
		Command:     "migrations.up",
		LogFormat:   opts.logFormat,
		LogLevel:    opts.logLevel,
		MetricsAddr: opts.metricsAddr,
		LogWriter:   cliobs.OutputMode{LogFormat: opts.logFormat, JSONDocument: opts.jsonOutput}.LogWriter(cmd.OutOrStdout(), cmd.ErrOrStderr()),
	})
	if err != nil {
		return err
	}
	defer shutdownObservability(runtime)
	runtime.ShareWithRun(cmd.Context())
	// Under --json the document is the output, so everything written for a
	// person goes to standard error. A `=== MIGRATE UP ===` banner in front of
	// it would reach the caller as a parse error rather than as a help.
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
	requestedMigrationsDir := migrationsDir
	settings, err := parseMigrationSettings(resolvedOpts)
	if err != nil {
		return err
	}
	if err := refuseEmptyToVersion(resolvedOpts.toVersion); err != nil {
		return err
	}
	source, err := resolveMigrations(cmd, migrationsDir, settings.dirFormat, opts)
	if err != nil {
		return err
	}
	lintPathPrefix := lintPathPrefixForSource(requestedMigrationsDir, source)
	migrationsFS := source.FileSystem
	document.ServerDetails.Options.Source = migrationsFS
	migrationsDir = source.Display
	settings.dirFormat = source.DirFormat
	if err := refuseToVersionNoFileSpells(migrationsFS, settings.dirFormat, resolvedOpts.toVersion); err != nil {
		return err
	}

	if err := runIntegrityGate(cmd.Context(), cmd.ErrOrStderr(), emit, runtime, source, settings.dirFormat, integrityPolicy, opts); err != nil {
		return err
	}

	if opts.verbose {
		emit.Printf("Connecting to database: %s\n", dburldisplay.Format(dbURL))
	}

	timeouts, err := migrateflags.ParseMigrationTimeouts(lockTimeout, statementTimeout)
	if err != nil {
		return err
	}
	conn, err := connectTarget(cmd, projectCfg, dbURL, timeouts, settings.connectTimeout)
	if err != nil {
		return err
	}
	defer dbschema.CloseAndWarn(conn)
	// From here on every document names the server that answered, including
	// the document of a run that fails before it selects anything.
	document.Dialect = conn.Info().Dialect

	// Before any migrator call: a decision taken after the first write answers
	// nothing.
	if err := decideConnected(cmd, projectCfg, lockRequest, conn, timeouts); err != nil {
		return err
	}

	// The gate validates its policy against the rules of the engine owners,
	// and splits and checks the pending migrations with them.
	lintRuntime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return fmt.Errorf("error loading migration lint policy: %w", err)
	}
	lintPolicy, err := migrationlintgate.LoadPolicy(lintRuntime, migrationsFS, conn.Info().Dialect)
	if err != nil {
		return fmt.Errorf("error loading migration lint policy: %w", err)
	}
	lintPolicy = settings.gatePolicy(lintPolicy).WithMigrationFormats(migrator.MigrationFormatsOf(conn)).
		WithSessionSchema(cmp.Or(conn.Info().UnqualifiedSchema, conn.Info().Schema))
	// Before the first migration, because it says which server the gate about
	// to run planned against.
	emitLintPolicyVersionNote(emit, lintPolicy)
	if err := requireLockTimeoutForOnlineMode(lintPolicy, conn.Info().Dialect, timeouts); err != nil {
		return err
	}

	// Set dry run mode if requested
	conn.SchemaWriter().SetDryRun(opts.dryRun)

	// Online-DDL routing: `-- +ptah online_ddl_tool=...` directives always
	// work; the ptah.yaml online_ddl section adds automatic routing of
	// ALTERs on tables above the configured row threshold.
	interceptor := onlineddl.New(projectCfg.OnlineDDL).WithDryRun(opts.dryRun).
		WithOutput(cliobs.NewOutputWriter(humanOutput(cmd, opts), runtime, "online DDL output"))

	mig, err := newUpMigrator(upMigratorOptions{
		conn:             conn,
		migrationsFS:     migrationsFS,
		interceptor:      interceptor,
		settings:         settings,
		timeouts:         timeouts,
		atlasEnv:         atlasEnv,
		migrationsSchema: migrationsSchema,
		migrationsTable:  migrationsTable,
		projectCfg:       projectCfg,
		runtime:          runtime,
		opts:             opts,
	})
	if err != nil {
		return err
	}
	document.Migrator = mig
	toVersion, err := resolveToVersion(mig, resolvedOpts.toVersion)
	if err != nil {
		return err
	}
	if err := expected.refuseDisagreeingNumbers(mig); err != nil {
		return err
	}

	drift, releaseShadow, err := prepareDriftCheck(cmd, resolvedOpts, projectCfg, dbURL, settings, source.Schemas, conn, mig)
	if err != nil {
		return err
	}
	defer releaseShadow()

	status, err := readStatusWithoutInitializing(cmd.Context(), conn, mig)
	if err != nil {
		return fmt.Errorf("error getting migration status: %w", err)
	}

	report := &planReport{
		emit:      emit,
		opts:      opts,
		mig:       mig,
		settings:  settings,
		status:    status,
		onlineCfg: projectCfg.OnlineDDL,
		dbURL:     dbURL,
		dialect:   conn.Info().Dialect,
		dir:       migrationsDir,
	}
	emitPlanOutput := report.write

	// A bounded run does not take this shortcut. Whether the target is still
	// reachable is decided under the migration lock, where the recorded history
	// cannot move underneath the answer, and the status read above happens
	// before that lock exists. Returning here would report success for a run
	// that never reached the version the operator named.
	//
	// Nor does a run with an expected sequence, for the same reason: the
	// comparison is with what the migrator selects under its lock, and an
	// unlocked "nothing pending" is not that selection. A drift check runs
	// under that lock too, and an up-to-date database can still have drifted.
	if !status.HasPendingChanges && toVersion == 0 && expected == nil && drift == nil {
		// An applied migration whose file no longer accounts for the checksum
		// the database recorded is neither a pending change nor a dirty
		// revision, so both fields above are silent about it and this shortcut
		// answers "up to date" over an edited history (stokaro/ptah#3438). The
		// question is asked through the migrator, which is the same rule
		// MigrateUp applies on the path that reaches it, rather than a second
		// reading of the same revision rows. The read is unlocked because the
		// decision it guards is: the status above is unlocked too, so a lock
		// here would claim more than the shortcut can.
		if err := verifyChecksumsWithoutInitializing(cmd.Context(), conn, mig); err != nil &&
			!mig.AppliesOverMissingMigration(err) {
			return err
		}
		emitPlanOutput()
		cliobs.ObserveNoopMigration(context.Background(), runtime.Observer(), "ptah.migrate.up",
			migrator.ObservationAttribute{Key: "db.system", Value: conn.Info().Dialect},
			migrator.ObservationAttribute{Key: "migration.direction", Value: "up"},
			mig.VersionAttribute("migration.current_version", status.CurrentVersion),
			mig.VersionAttribute("migration.target_version", status.CurrentVersion),
			migrator.ObservationAttribute{Key: "migration.pending_count", Value: 0},
		)
		emit.Println("✅ Database is already up to date!")
		return document.Write(cmd.Context(), migrator.RunEvidence{After: status, DryRun: opts.dryRun})
	}

	if settings.execOrder == migrator.ExecOrderLinear && len(status.OutOfOrderMigrations) > 0 {
		return mig.OutOfOrderRefusal(status.CurrentVersion, status.OutOfOrderMigrations)
	}
	preflightHook := dbcli.LockedMigrationPreflightHook(opts.dryRun, upPreflightOptions(resolvedOpts, dbURL, conn, mig),
		emit, preflightOutput(cmd, opts, runtime))
	addedBack := &addedBackRecord{} // stays empty where --allow-destructive turns the gate off
	if !opts.allowDestructive {
		preflightHook = dbcli.CombineMigrationHooks(
			lockedDestructiveLintHook(lintRuntime, migrationsFS, lintPolicy, lintPathPrefix, startStateOf(conn), addedBack),
			preflightHook,
		)
	}
	preflightHook = dbcli.CombineMigrationHooks(
		func(context.Context, migrator.MigrationPlan) error {
			emitPlanOutput()
			return nil
		},
		preflightHook,
	)

	// Last on every path from here, so it follows any line that says success.
	defer emitLostLogEntries(emit, opts, mig)

	// Run migrations
	startedAt := time.Now()
	outcome := applyPendingMigrations(cmd, conn, mig, opts, toVersion, preflightHook, addedBack.of, planGuards{expected, drift}, document)
	reportDriftCheck(cmd, emit, drift)
	// A pre-migration hook is work a run does before applying something, so a
	// selection that came out empty passes none of them, the report above
	// included. That report is what says why nothing was applied, and a bounded
	// run against a database already at its target is where an operator has
	// nothing else to read.
	if outcome.selectedNothing() {
		emitPlanOutput()
	}
	finalStatus := outcome.status
	if err := outcome.err(); err != nil {
		return driftExitStatus(document.ServerDetails.Explain(err))
	}
	checksDeferred := outcome.checksDeferred
	publishDeploymentReportIfNeeded(cmd.Context(), runtime, emit, deploymentReportPublication{
		source:     source.OCI,
		dialect:    conn.Info().Dialect,
		before:     status,
		after:      finalStatus,
		startedAt:  startedAt,
		finishedAt: time.Now(),
		dryRun:     opts.dryRun,
		skip:       opts.skipReport,
		label:      opts.deploymentLabel,
		keyed:      mig.KeyedByPosition(),
	})

	if !opts.jsonOutput {
		emitMigrateUpSummary(emit, opts, mig, outcome)
		emit.Printf("%s", migraterun.DeferredChecksNotice(mig.VersionLabels(checksDeferred)))
	}
	return nil
}

// emitLostLogEntries tells a person that the migration log did not get
// everything the run tried to write. Under --json the document says it.
func emitLostLogEntries(emit cliobs.Emitter, opts *options, mig *migrator.Migrator) {
	if notice := dbcli.LostLogEntriesNotice(mig.MigrationLogReport()); notice != "" && !opts.jsonOutput {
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

// planReport is the block a run prints about the work it is about to do: where
// it is connected, which directory it read, and what that directory holds
// against the recorded history.
type planReport struct {
	emit cliobs.Emitter
	opts *options
	// mig names each version as a person reads it: an Atlas file whose
	// version is not a number runs under an order key no file name spells.
	mig       *migrator.Migrator
	settings  parsedMigrationSettings
	status    *migrator.MigrationStatus
	onlineCfg projectconfig.OnlineDDLConfig
	dbURL     string
	dialect   string
	dir       string
	written   bool
}

// write prints the report, and prints nothing on a second call.
//
// Writing it once is a property of the report rather than of any caller: a run
// asks for it at the first moment it knows what it will do, and which moment
// that is depends on whether the selection came out empty. A caller that had to
// know whether another already wrote it would be keeping two readings of that
// question in agreement.
func (r *planReport) write() {
	if r.written {
		return
	}
	r.written = true
	if r.opts.dryRun {
		r.emit.Println("=== DRY RUN MODE ===")
		r.emit.Println("No actual changes will be made to the database")
		r.emit.Println()
	}

	r.emit.Println("=== MIGRATE UP ===")
	r.emit.Printf("Database: %s\n", dburldisplay.Format(r.dbURL))
	r.emit.Printf("Dialect: %s\n", r.dialect)
	r.emit.Printf("Migrations directory: %s\n", r.dir)
	r.emit.Printf("Migration directory format: %s\n", r.settings.dirFormat)
	r.emit.Printf("Transaction mode: %s\n", r.settings.txMode)
	if r.settings.lockName.Explicit() {
		r.emit.Printf("Migration lock: %s\n", r.settings.lockName.Value)
	}
	r.emit.Println()

	if r.onlineCfg.Enabled() {
		r.emit.Printf("Online DDL: tool=%s threshold_rows=%d\n", r.onlineCfg.Tool, r.onlineCfg.ThresholdRows)
	}
	r.emit.Printf("Current version: %s\n", r.mig.VersionLabel(r.status.CurrentVersion))
	r.emit.Printf("Total migrations: %d\n", r.status.TotalMigrations)
	r.emit.Printf("Pending migrations: %d\n", len(r.status.PendingMigrations))
	if len(r.status.OutOfOrderMigrations) > 0 {
		r.emit.Printf("Out-of-order migrations: %v\n", r.mig.VersionLabels(r.status.OutOfOrderMigrations))
	}
	if r.opts.verbose {
		r.emit.Printf("Pending migration versions: %v\n", r.mig.VersionLabels(r.status.PendingMigrations))
		if len(r.status.OutOfOrderMigrations) > 0 {
			r.emit.Printf("Out-of-order migration versions: %v\n", r.mig.VersionLabels(r.status.OutOfOrderMigrations))
		}
	}
	writeRepeatableStatus(r.emit, r.status.Repeatables)
	r.emit.Println()
}

// writeRepeatableStatus prints the repeatable migrations that are not applied
// as they stand, one line each, in the order an up run executes them, and the
// records no file of the directory carries, which the run leaves alone. A
// directory and a database without repeatable migrations print nothing.
func writeRepeatableStatus(emit cliobs.Emitter, records []migrator.RepeatableRecord) {
	var files, waiting, orphaned []migrator.RepeatableRecord
	for _, record := range records {
		switch {
		case record.Orphaned:
			orphaned = append(orphaned, record)
		case record.State == migrator.RepeatableStateApplied:
			files = append(files, record)
		default:
			files = append(files, record)
			waiting = append(waiting, record)
		}
	}
	if len(files) > 0 {
		emit.Printf("Repeatable migrations: %d, not applied as they stand: %d\n", len(files), len(waiting))
	}
	for _, record := range waiting {
		emit.Printf("  %s %s %s\n", record.Identity, record.State, record.Checksum)
	}
	if len(orphaned) > 0 {
		emit.Printf("Repeatable migration records with no file in the directory: %d\n", len(orphaned))
	}
	for _, record := range orphaned {
		line := "  " + record.Identity + " " + record.State
		if record.AppliedChecksum != "" {
			line += " " + record.AppliedChecksum
		}
		emit.Println(line)
	}
}

// migrateUpOutcome is one run and everything the command has to say about it.
type migrateUpOutcome struct {
	status         *migrator.MigrationStatus
	plan           *migrator.MigrationPlan
	checksDeferred []int64
	runErr         error
	statusErr      error
}

// selectedCount is how many migrations this run set out to apply. A run whose
// plan was never selected counts nothing rather than falling back to the
// pending list, which is the number the bound was asked to narrow.
func (o migrateUpOutcome) selectedCount() int {
	if o.plan == nil {
		return 0
	}
	return len(o.plan.Versions)
}

// selectedRepeatables is the repeatable work this run selected under its
// lock, none when no plan was selected.
func (o migrateUpOutcome) selectedRepeatables() []migrator.RepeatableWork {
	if o.plan == nil {
		return nil
	}
	return o.plan.Repeatables
}

// selectedNothing reports a run whose migrator reached a decision, under its own
// lock, to apply nothing. A run refused before the plan was built is not this:
// it never decided what it would do, so it has nothing to say about it.
func (o migrateUpOutcome) selectedNothing() bool {
	return o.plan != nil && len(o.plan.Versions) == 0 && len(o.plan.Repeatables) == 0
}

// err is the failure the command returns, in the order the caller can act on:
// the run's own error first, and the unreadable status only when the run
// itself succeeded.
func (o migrateUpOutcome) err() error {
	if o.runErr != nil {
		// The postcondition case is classified FIRST, and the order is the
		// point: its error unwraps to a CheckFailedError, so the branch below
		// would replace an outcome that says "applied" with advice to rerun
		// with --skip-checks -- a retry that runs nothing, because the
		// migration is already applied, and that loses the only sentence the
		// operator needed.
		if postErr, ok := errors.AsType[*migrator.PostMigrationCheckFailedError](o.runErr); ok {
			return fmt.Errorf("error running migrations: %w", postErr)
		}
		// A check evaluated again where the body converts its column fails
		// inside the body, and the run records the migration as failed. The
		// whole text says so, and why a check that held at the start fails;
		// the precondition refusal below writes no revision row and says
		// neither.
		if _, failed := errors.AsType[*migrator.FailedMigrationError](o.runErr); failed {
			return fmt.Errorf("error running migrations: %w", o.runErr)
		}
		if checkErr, ok := errors.AsType[*migrator.CheckFailedError](o.runErr); ok {
			// Use the waiver's shared kind recognition so every check naming
			// --allow-value-rounding avoids advice to skip every other check too.
			valueLoss := migrator.ValueRounding{Allowed: true}
			if valueLoss.Waives(migrator.Check{Kind: checkErr.Kind}) {
				return checkErr
			}
			return fmt.Errorf("%w\nrerun with --skip-checks to bypass this pre-migration check after review", checkErr)
		}
		return fmt.Errorf("error running migrations: %w", o.runErr)
	}
	if o.statusErr != nil {
		return fmt.Errorf("error getting final migration status: %w", o.statusErr)
	}
	return nil
}

// applyPendingMigrations runs the migrations and gathers the run's evidence.
//
// The status is read on both paths, and the failing one is why: a run that
// stopped is exactly the run whose caller has to be told what the database now
// holds. A status that cannot be read leaves the outcome unknown rather than
// replacing it with a guess, and the document is written before either failure
// is returned.
func applyPendingMigrations(
	cmd *cobra.Command,
	conn *dbschema.DatabaseConnection,
	mig *migrator.Migrator,
	opts *options,
	toVersion int64,
	preflightHook migrator.PreMigrationHook,
	addedBack func(int64) []migrator.AddedBackConstraint,
	guards planGuards,
	document *migraterun.Document,
) migrateUpOutcome {
	outcome := migrateUpOutcome{}
	// The selected plan is captured rather than derived from the pending list
	// afterwards: a limit, a target version or a checkpoint narrows what the
	// migrator selected under its own lock, and a document that reported the
	// pending list would name work this run never intended to do.
	//
	// The run watches the command's context, which an interrupt cancels. The
	// root command reports an interrupted process with a signal status, so a
	// migration that kept executing after the signal would commit behind a
	// status that says it was stopped.
	outcome.runErr = mig.MigrateUpWithOptions(cmd.Context(), migrator.MigrateUpOptions{
		Amount:        opts.limit,
		TargetVersion: toVersion,
		// The native surface hands the migrator an operator's exact version, so
		// a run that cannot reach it is an error here. `ptah-compat migrate
		// apply --to-version` keeps the Atlas answer, which is an empty run and
		// exit 0.
		RefuseTargetVersionAlreadyPassed: true,
		AllowDirty:                       opts.allowDirty,
		Preflight:                        preflightHook,
		// What the destructive gate let through because a file adds the
		// constraint back; the migrator verifies it before each commit.
		AddedBack: addedBack,
		PlanObserver: func(_ context.Context, plan migrator.MigrationPlan) {
			outcome.plan = &plan
		},
		ChecksDeferredObserver: func(_ context.Context, versions []int64) {
			outcome.checksDeferred = versions
		},
		// Nil when neither --expect-sequence nor --check-drift was given. It
		// runs right after the plan observer and before the preflight hook, so
		// no dump, lint or external command acts on a selection nobody
		// approved or on a database that drifted.
		PlanGuard: guards.guard(),
	})

	// The status read does not inherit the cancelation: after an interrupt it
	// is the only account of which migrations committed before the signal.
	status, statusErr := readStatusWithoutInitializing(context.WithoutCancel(cmd.Context()), conn, mig)
	if statusErr != nil {
		outcome.statusErr = statusErr
		status = nil
	}
	outcome.status = status
	if err := document.Write(cmd.Context(), migrator.RunEvidence{
		Plan:       outcome.plan,
		After:      status,
		Err:        outcome.runErr,
		DryRun:     opts.dryRun,
		DriftCheck: guards.drift.Found(),
	}); err != nil && outcome.runErr == nil {
		outcome.runErr = err
	}
	return outcome
}

// Command is the command a run document names.
const Command = "migrations up"

// preflightOutput is where a pre-flight hook's output goes. It is written for
// a person, so under --json it joins the rest of that output on standard
// error, out of the document.
// upPreflightOptions are the pre-flight hooks resolved configures for a run of
// mig against conn.
func upPreflightOptions(resolved options, dbURL string, conn *dbschema.DatabaseConnection, mig *migrator.Migrator) preflight.Options {
	return preflight.Options{
		Direction:          preflight.DirectionUp,
		DatabaseURL:        dbURL,
		DisplayDatabaseURL: dburldisplay.Format(dbURL),
		Dialect:            conn.Info().Dialect,
		KeyedByPosition:    mig.KeyedByPosition(),
		Command:            resolved.preUpHook,
		CommandOrigin:      resolved.preUpHookOrigin,
		PostgresDumpDir:    resolved.pgDumpTo,
		MySQLDumpDir:       resolved.mySQLDumpTo,
		WebhookURL:         resolved.webhook,
	}
}

func preflightOutput(cmd *cobra.Command, opts *options, runtime *cliobs.Runtime) io.Writer {
	return cliobs.NewOutputWriter(humanOutput(cmd, opts), runtime, "pre-flight output")
}

// humanOutput selects where this command's human-facing output goes.
func humanOutput(cmd *cobra.Command, opts *options) io.Writer {
	if opts.jsonOutput {
		return cmd.ErrOrStderr()
	}
	return cmd.OutOrStdout()
}

// upMigratorOptions is what the run has resolved by the time it can build a
// migrator: the connection, the directory, and every setting the flags, the
// project config and the directives agreed on.
type upMigratorOptions struct {
	conn             *dbschema.DatabaseConnection
	migrationsFS     fs.FS
	interceptor      migrator.StatementInterceptor
	settings         parsedMigrationSettings
	timeouts         migrationfile.Timeouts
	atlasEnv         string
	migrationsSchema string
	migrationsTable  string
	projectCfg       projectconfig.Config
	runtime          *cliobs.Runtime
	opts             *options
}

// newUpMigrator assembles the migrator the run applies with.
//
// It is a function of its own because the assembly is a list: every setting
// the command resolved arrives here, and a list that grows inside the command
// makes the command longer without making it say more.
func newUpMigrator(in upMigratorOptions) (*migrator.Migrator, error) {
	options := []migrator.FSProviderOption{
		migrator.WithStatementInterceptor(in.interceptor),
		migrator.WithMigrationDirFormat(in.settings.dirFormat),
		migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: in.atlasEnv}),
		migrator.WithRepeatableMigrations(),
	}
	if in.settings.runner.TransactionOwner() == lintext.TransactionOwnerFile {
		options = append(options, migrator.WithOwnTransactions())
	}
	mig, err := migrator.NewFSMigrator(in.conn, in.migrationsFS, options...)
	if err != nil {
		return nil, fmt.Errorf("error registering migrations: %w", err)
	}
	return mig.WithMigrationsTable(in.migrationsSchema, in.migrationsTable).
		WithMigrationsEngine(in.opts.migrationsEngine).
		WithActor(in.opts.actor).
		WithActorOrigin(in.opts.actorOrigin).
		WithRunReference(in.opts.runReference).
		WithMigrationLog(in.projectCfg.Migration.MigrationLogEnabled()).
		WithRevisionTableFormat(in.settings.revisionFormat).
		WithDefaultTimeouts(in.timeouts).
		WithTransactionSQL(in.projectCfg.Transaction.Statements()).
		WithPlannedSQLCheck(in.projectCfg.MigrationCheck()).
		WithExecOrder(in.settings.execOrder).
		WithTransactionMode(in.settings.txMode).
		WithMigrationLockTimeout(in.settings.migrationLockTimeout).
		WithMigrationLockName(in.settings.lockName.Value).
		WithSkipChecks(in.opts.skipChecks).
		WithValueRounding(migrator.ValueRounding{Allowed: in.opts.allowValueRounding, Request: valuerounding.Request}).
		WithLogger(slog.New(readFloor{
			Handler: in.runtime.Logger().Handler(),
			// Only the unlocked reads put the writer in dry-run mode behind a
			// run that did not ask for one.
			quiet: func() bool { return !in.opts.dryRun && in.conn.SchemaWriter().IsDryRun() },
		})).
		WithObserver(in.runtime.Observer()), nil
}

// emitLintPolicyVersionNote says what the policy's declared server version
// resolved to when it named no measured release line.
//
// A gate that planned against a different release than the one the policy
// names is still a gate, and an apply that ran it without a word would report
// nothing between "the gate passed on your server" and "the gate passed on the
// nearest one we have measured".
func emitLintPolicyVersionNote(emit cliobs.Emitter, policy migrationlintgate.Policy) {
	note := policy.ServerVersionNote()
	if note == "" {
		return
	}
	emit.Printf("Migration lint policy: %s\n", note)
}

// requireLockTimeoutForOnlineMode refuses an online-mode run on PostgreSQL
// that set no lock timeout.
//
// It is the one requirement no reading of the SQL can carry. An ADD COLUMN
// that edits only the catalog still takes ACCESS EXCLUSIVE for an instant, and
// if anything holds a conflicting lock the ALTER waits -- with every later
// reader and writer of that table waiting behind it, because the lock queue is
// first in, first out. So a statement the mode calls online can take an
// application down for as long as somebody else's SELECT runs, and a timeout
// is what turns that wait into a failed statement somebody can retry.
//
// The transaction mode does not change the answer. A migration that runs
// outside a transaction takes the timeout on its session, and such a file is
// where the online form of a constraint lives: `ADD CONSTRAINT ... NOT VALID`
// takes ACCESS EXCLUSIVE for an instant like any other ALTER, and it is marked
// no_transaction only so the VALIDATE after it scans under the weaker lock
// (stokaro/ptah#3501).
//
// PostgreSQL only: the MySQL family has no lock_timeout with this meaning, and
// the clause its statements carry makes the server refuse rather than queue.
func requireLockTimeoutForOnlineMode(
	policy migrationlintgate.Policy,
	dialect string,
	timeouts migrationfile.Timeouts,
) error {
	if !policy.RequiresOnline() || !platform.IsPostgresFamily(dialect) || timeouts.HasLockTimeout {
		return nil
	}
	return fmt.Errorf(
		"online mode requires a lock timeout on PostgreSQL: a statement that takes ACCESS EXCLUSIVE "+
			"for an instant still queues behind any conflicting lock, and every later reader and writer "+
			"of that table queues behind it. Set --%s, or migration.lock_timeout in the project config",
		lockTimeoutFlag,
	)
}

// emitMigrateUpSummary prints the closing run summary.
//
// A dry run reports the plan the migrator selected while holding its own lock,
// so --limit, --to-version, the execution order and a checkpoint each narrow
// the count the same way they narrow the work. Recomputing it from the pending
// list read before the lock would name migrations the run had already decided
// to leave alone.
func emitMigrateUpSummary(emit cliobs.Emitter, opts *options, mig *migrator.Migrator, outcome migrateUpOutcome) {
	emit.Println()
	if opts.dryRun {
		emit.Println("✅ Dry run completed successfully!")
		emit.Printf("Would have applied %d migrations\n", outcome.selectedCount())
		if repeatables := outcome.selectedRepeatables(); len(repeatables) > 0 {
			emit.Printf("Would have run %d repeatable migrations:\n", len(repeatables))
			writeRepeatableWork(emit, repeatables)
		}
		return
	}
	emit.Println("✅ Migrations completed successfully!")
	emit.Printf("Database is now at version: %s\n", mig.VersionLabel(outcome.status.CurrentVersion))
	if repeatables := outcome.selectedRepeatables(); len(repeatables) > 0 {
		emit.Printf("Ran %d repeatable migrations:\n", len(repeatables))
		writeRepeatableWork(emit, repeatables)
	}
}

// writeRepeatableWork prints selected repeatable work, one line each, in run
// order.
func writeRepeatableWork(emit cliobs.Emitter, work []migrator.RepeatableWork) {
	for _, item := range work {
		emit.Printf("  %s %s %s\n", item.Identity, item.Reason, item.Checksum)
	}
}

func lintPathPrefixForSource(requested string, source migrationsource.Source) string {
	if source.OCI != nil {
		return filepath.ToSlash(source.Display)
	}
	return filepath.ToSlash(requested)
}

// runIntegrityGate verifies the resolved migration filesystem before anything
// is applied and then qualifies what that verification established.
//
// Both contracts — the always-on hashed gate (#955) and the stricter
// --verify-sum, where a MISSING sum file is itself an error — check a directory
// against the sum stored beside it, so both get the same provenance qualifier
// when the directory came from a movable OCI tag (#944). They are one call
// rather than two branches here because `up` holding a private copy of the
// first is what let five other verbs execute directories `up` refused, and a
// private copy of the second would have the same shape.
func runIntegrityGate(
	ctx context.Context,
	notice io.Writer,
	emit cliobs.Emitter,
	runtime *cliobs.Runtime,
	source migrationsource.Source,
	format migrationfile.DirFormat,
	integrityPolicy migrationintegrity.Policy,
	opts *options,
) error {
	return migrationsource.Verify(ctx, notice, emit, runtime, source, format, integrityPolicy, migrationsource.VerifyOptions{
		RequireSum: opts.verifySum,
		Verbose:    opts.verbose,
	})
}

// checkDeploymentLabel refuses a label the report could not carry, and a typed
// one on a run that was told to attach no report. It asks neither a registry
// nor a database, so the run refuses before it opens one: the report is
// published after the migrations, where a refusal comes too late.
func checkDeploymentLabel(cmd *cobra.Command, opts options) error {
	if err := deploymentreport.ValidateLabel(opts.deploymentLabel); err != nil {
		return cmdflags.WithEnvSource(cmd.Flags(), fmt.Errorf("--%s: %w", deploymentLabelFlag, err), deploymentLabelFlag)
	}
	if opts.skipReport && cmdflags.SetOnCommandLine(cmd.Flags(), deploymentLabelFlag) {
		return fmt.Errorf("--%s names the deployment report, and --%s attaches none", deploymentLabelFlag, skipReportFlag)
	}
	return nil
}

// resolveMigrations reads the migration directory the run applies. A typed
// --deployment-label is refused over a source no report can be attached to.
func resolveMigrations(
	cmd *cobra.Command, migrationsDir string, format migrationfile.DirFormat, opts *options,
) (migrationsource.Source, error) {
	source, err := migrationsource.Resolve(cmd.Context(), migrationsDir, migrationsource.Options{
		DirFormat: format,
		PlainHTTP: opts.plainHTTP,
	})
	if err != nil {
		return migrationsource.Source{}, err
	}
	if source.OCI == nil && cmdflags.SetOnCommandLine(cmd.Flags(), deploymentLabelFlag) {
		return migrationsource.Source{}, fmt.Errorf(
			"--%s names the deployment report of an OCI migration artifact, and --%s %s is not one",
			deploymentLabelFlag, migrationsFlag, source.Display)
	}
	return source, nil
}

func publishDeploymentReportIfNeeded(
	ctx context.Context,
	runtime *cliobs.Runtime,
	emit cliobs.Emitter,
	publication deploymentReportPublication,
) {
	if publication.dryRun ||
		publication.skip ||
		publication.source == nil ||
		!deploymentreport.HasAppliedChanges(publication.before, publication.after) {
		return
	}
	// Said rather than attempted: the write would fail on every run, and a
	// warning that cannot go away teaches readers to skip warnings.
	if !publication.source.Attachable {
		emit.Printf("Note: no deployment report was attached: %s is in object storage, which keeps no referrers\n",
			publication.source.Reference)
		return
	}
	publishDeploymentReportBestEffort(
		ctx,
		runtime,
		emit,
		publication.source,
		deploymentreport.SuccessfulOptions{
			Subject:         publication.source.Descriptor,
			Dialect:         publication.dialect,
			Before:          publication.before,
			After:           publication.after,
			StartedAt:       publication.startedAt,
			FinishedAt:      publication.finishedAt,
			Label:           publication.label,
			KeyedByPosition: publication.keyed,
		},
	)
}

func publishDeploymentReportBestEffort(
	ctx context.Context,
	runtime *cliobs.Runtime,
	emit cliobs.Emitter,
	source *migrationsource.OCI,
	opts deploymentreport.SuccessfulOptions,
) {
	_, reportErr := deploymentreport.PublishSuccessful(
		ctx,
		source.Client,
		source.Reference,
		opts,
	)
	if reportErr != nil {
		runtime.Logger().Warn("failed to attach OCI deployment report", "error", reportErr)
		emit.Printf("Warning: migrations succeeded, but the OCI deployment report could not be attached: %s\n", reportErr)
	}
}

func shutdownObservability(runtime *cliobs.Runtime) {
	ctx, cancel := context.WithTimeout(context.Background(), cliobs.ShutdownTimeout)
	defer cancel()
	if err := runtime.Shutdown(ctx); err != nil {
		runtime.Logger().Warn("failed to shut down observability", "error", err)
	}
}

func lintPendingDestructive(
	ctx context.Context,
	runtime lint.Runtime,
	fsys fs.FS,
	pending migrationlintgate.Pending,
	dialect,
	pathPrefix string,
) ([]lint.Finding, error) {
	return migrationlintgate.Analyze(ctx, runtime, fsys, pending, dialect, pathPrefix)
}

// pendingWork is what the gate judges of a plan: every versioned migration it
// applies, and every repeatable migration it runs, which a plan selects only
// when the file is new, changed or retried.
func pendingWork(plan migrator.MigrationPlan) migrationlintgate.Pending {
	pending := migrationlintgate.Pending{Versions: plan.Versions}
	for _, work := range plan.Repeatables {
		pending.Repeatables = append(pending.Repeatables, work.Path)
	}
	return pending
}

// startState is what the target reports about the state the first pending
// version starts from: the SQLite columns, the generated columns,
// and the named constraints.
type startState struct {
	generated   []lintext.BaselineColumn
	columns     []lintext.BaselineColumn
	constraints []lintext.BaselineConstraint
	// defaultSchema is the schema whose tables the read writes without a
	// schema, and searchPath the schemas the target resolves a table written
	// without one in ([lintext.Baseline.SearchPath]).
	defaultSchema string
	searchPath    []string
}

// startStateOf reads the state the first pending version starts from off the
// database conn reaches. A generated column stores no client input, so a
// drop and re-add may preserve the data on any target that reports it.
// A plan can also drop a constraint around a type change and add it back.
func startStateOf(conn *dbschema.DatabaseConnection) func(context.Context, int64) (startState, error) {
	described, _ := platform.Lookup(conn.Info().Dialect)
	readColumns := described.Lint.TrackPendingRebuildColumns
	return func(ctx context.Context, version int64) (startState, error) {
		schema, err := conn.Reader().ReadSchemaContext(readscope.Report(ctx))
		if err != nil {
			return startState{}, err
		}
		info := conn.Info()
		state := startState{
			constraints:   lintbaseline.Constraints(schema, version),
			defaultSchema: info.Schema,
			searchPath:    slices.Clone(info.IdentifierSemantics.SearchPath),
		}
		for _, table := range schema.Tables {
			for _, column := range table.Columns {
				generated := column.GeneratedExpression != nil && strings.TrimSpace(*column.GeneratedExpression) != ""
				baseline := lintext.BaselineColumn{
					Version: version, Schema: table.Schema, Table: table.Name, Name: column.Name, Generated: generated,
				}
				if generated {
					state.generated = append(state.generated, baseline)
				}
				if readColumns {
					state.columns = append(state.columns, baseline)
				}
			}
		}
		return state, nil
	}
}

// lockedDestructiveLintHook refuses a plan whose pending migrations carry a
// blocking data-safety finding. For a SQLite rebuild, it reads the target's
// columns before judging the copy, following changes in earlier pending
// files. A finding about a generated column or a constraint can also call for
// the starting state. A generated column dropped and added back as generated
// loses no value a client wrote, and a constraint dropped and added back with
// its original definition is preserved.
//
// The files cannot prove that nothing between a drop and its add-back runs
// code a user wrote, so the constraints a judgment with the state lets
// through go into record, and the migrator verifies each one on the server
// before the version commits ([migrator.MigrateUpOptions.AddedBack]).
func lockedDestructiveLintHook(
	runtime lint.Runtime,
	fsys fs.FS,
	policy migrationlintgate.Policy,
	pathPrefix string,
	start func(context.Context, int64) (startState, error),
	record *addedBackRecord,
) migrator.PreMigrationHook {
	return func(ctx context.Context, plan migrator.MigrationPlan) error {
		pending := pendingWork(plan)
		if start != nil {
			firstVersion := int64(0)
			if len(pending.Versions) > 0 {
				firstVersion = pending.Versions[0]
			}
			pending.ReadRebuildColumnsAtStart = func(ctx context.Context) ([]lintext.BaselineColumn, error) {
				state, err := start(ctx, firstVersion)
				return state.columns, err
			}
		}
		result, err := migrationlintgate.AnalyzePending(ctx, runtime, fsys, pending, policy, pathPrefix)
		if native := (*migrationlintgate.NativeMigrationsError)(nil); errors.As(err, &native) {
			return fmt.Errorf("%w; review them and rerun with --allow-destructive", err)
		}
		if err != nil {
			return fmt.Errorf("error checking pending migration safety: %w", err)
		}
		findings := result.Findings
		if len(findings) > 0 && start != nil && len(pending.Versions) > 0 && slices.Contains(result.AddBackVersions, pending.Versions[0]) {
			state, err := start(ctx, pending.Versions[0])
			if err != nil {
				return fmt.Errorf(
					"%s; rerun with --allow-destructive after review:\n%s\nerror reading the state of the target, which may show a drop as added back: %w",
					gateRefusal(findings),
					formatDestructiveFindings(findings),
					err,
				)
			}
			pending.GeneratedAtStart, pending.ConstraintsAtStart = state.generated, state.constraints
			pending.DefaultSchemaAtStart, pending.SearchPathAtStart = state.defaultSchema, state.searchPath
			judged, err := migrationlintgate.AnalyzePending(ctx, runtime, fsys, pending, policy, pathPrefix)
			if err != nil {
				return fmt.Errorf("error checking pending migration safety: %w", err)
			}
			findings = judged.Findings
			record.set(judged.AddedBack, state.defaultSchema)
		}
		if len(findings) > 0 {
			return fmt.Errorf(
				"%s; rerun with --allow-destructive after review:\n%s",
				gateRefusal(findings),
				formatDestructiveFindings(findings),
			)
		}
		return nil
	}
}

// addedBackRecord holds the constraints the destructive gate let through
// because a pending version adds them back, for the migrator to verify. A nil
// record holds none: the gate did not run, as under --allow-destructive.
type addedBackRecord struct {
	byVersion map[int64][]migrator.AddedBackConstraint
}

// set records constraints, rows of the state the gate judged with. A row the
// state wrote without a schema is in defaultSchema, the schema the read
// writes no schema for.
func (r *addedBackRecord) set(constraints []lintext.BaselineConstraint, defaultSchema string) {
	if r == nil {
		return
	}
	r.byVersion = make(map[int64][]migrator.AddedBackConstraint)
	for _, constraint := range constraints {
		r.byVersion[constraint.Version] = append(r.byVersion[constraint.Version], migrator.AddedBackConstraint{
			Schema: cmp.Or(constraint.Schema, defaultSchema), Table: constraint.Table, Name: constraint.Name,
			GeneratedName: constraint.GeneratedName,
		})
	}
}

// of is [migrator.MigrateUpOptions.AddedBack].
func (r *addedBackRecord) of(version int64) []migrator.AddedBackConstraint {
	if r == nil {
		return nil
	}
	return r.byVersion[version]
}

// gateRefusal names what the gate refused on: the data-safety wording the
// default gate has always used, or the policy's own widening when a finding
// outside the data-safety rules is among them.
func gateRefusal(findings []lint.Finding) string {
	for _, finding := range findings {
		if !slices.Contains(migrationlintgate.ReportedRules(), finding.Rule) {
			return "pending migrations carry lint findings the policy's gate section blocks on"
		}
	}
	return "pending migrations contain destructive statements"
}

func formatDestructiveFindings(findings []lint.Finding) string {
	var b strings.Builder
	for _, finding := range findings {
		if finding.Line > 0 {
			fmt.Fprintf(&b, "- %s:%d %s %s: %s\n", finding.File, finding.Line, finding.Rule, finding.Severity, finding.Message)
			continue
		}
		fmt.Fprintf(&b, "- %s %s %s: %s\n", finding.File, finding.Rule, finding.Severity, finding.Message)
	}
	return strings.TrimRight(b.String(), "\n")
}

// readStatusWithoutInitializing reads the status without creating the revision
// table. Both reads run outside the migration lock, where a CREATE races every
// other first run; MigrateUp creates the table under the lock.
func readStatusWithoutInitializing(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	mig *migrator.Migrator,
) (*migrator.MigrationStatus, error) {
	restore := dbcli.SuppressSchemaWrites(conn)
	defer restore()
	return mig.GetMigrationStatus(ctx)
}

// verifyChecksumsWithoutInitializing is the checksum read of the "nothing
// pending" shortcut, made for the same reason and in the same mode as
// [readStatusWithoutInitializing].
func verifyChecksumsWithoutInitializing(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	mig *migrator.Migrator,
) error {
	restore := dbcli.SuppressSchemaWrites(conn)
	defer restore()
	_, err := mig.VerifyAppliedChecksums(ctx)
	return err
}

func authorizedProject(cmd *cobra.Command, path string) (projectconfig.Config, error) {
	projectCfg, err := dbcli.LoadProjectConfig(cmd, path)
	if err != nil {
		return projectconfig.Config{}, err
	}
	if err := onlineddl.AuthorizeConfig(cmd.Context(), projectCfg.OnlineDDL); err != nil {
		return projectconfig.Config{}, err
	}
	return projectCfg, nil
}
