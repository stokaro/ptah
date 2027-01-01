package migrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/config/projectconfig"
	"ptah.run/core/platform"
	"ptah.run/core/schemamodel"
	"ptah.run/core/schemasource"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/internal/checkscan"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/cli/internal/movedtables"
	"ptah.run/internal/cli/internal/secretrotation"
	"ptah.run/internal/cli/internal/tablerebuild"
	"ptah.run/internal/cli/internal/valuerounding"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/devclean"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/flagvalue"
	"ptah.run/internal/migrateops"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/migrationname"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/migrationsplit"
	"ptah.run/internal/migrationstate"
	"ptah.run/internal/migrationwrite"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/undecidednote"
	"ptah.run/migration/generator"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/schemadiff"
)

const (
	generateRootDirFlag          = "root-dir"
	generateSchemaFileFlag       = "schema-file"
	generateSchemaCmdFlag        = "schema-cmd"
	generateSchemaFormatFlag     = "schema-format"
	generateDBURLFlag            = "db-url"
	generateMigrationsDirFlag    = "migrations-dir"
	generateNameFlag             = "name"
	generateShadowDBFlag         = "shadow-db"
	generateCheckDestructiveFlag = "check-destructive"
	generateAllowDestructiveFlag = "allow-destructive"
	generateReportFormatFlag     = "report"
	generateReplayFlag           = "replay"
	generateDevURLFlag           = "dev-url"
	generateDirFormatFlag        = "dir-format"
	generateQualifierFlag        = "qualifier"
	generateExcludeFlag          = "exclude"
	generateIncludeFlag          = "include"
	generateMigrationFormatFlag  = "migration-format"
)

func NewMigrateGenerateCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "generate",
		Short: "Generate migration files from schema differences",
		Long: `Generate migration files from the difference between a desired schema and the current database schema.

When --shadow-db is set, or migrate.generate.shadow_db is configured in ptah.yaml, Ptah verifies
the generated candidate on the shadow database before writing files:
it drops all shadow objects, replays existing migrations, applies the candidate, re-introspects the schema,
and performs an up/down/up round-trip.

With --replay, the current state is derived without any access to the target
database: the existing migration directory is replayed on the disposable
--dev-url database (which is reset destructively first), and the next
migration is generated from the difference between that replayed state and
the desired schema sources. This lets CI generate the next migration from the
repository alone.

--exclude leaves the objects it selects out of the desired schema, out of the
current state, whether read from --db-url or replayed, and out of the shadow
verification, so the migration neither creates nor drops them. It takes the
selectors schema diff --exclude takes. Exclude in ptah.yaml or atlas.hcl
leaves its objects out the same way, and the flag adds to that list and never
replaces it.

--include keeps only the objects it selects on those same sides, after
--exclude, with the meaning schema apply --include gives it: the migration
neither creates nor drops anything else, so an object the migration history
created and the desired schema does not own stays as it is. Selectors that
select nothing are refused.

A column type change that converts values without an error and changes them,
such as a lower decimal scale or fractional-second precision, a decimal under a
floating-point type with fewer significant digits, a floating-point number under
a decimal or an integer, a timestamp under a date, or on the PostgreSQL family
and ClickHouse an array of these, and on ClickHouse a Map or a Tuple of them,
is refused while a row of the
database the plan reads holds a value the server would round or cut. The up
file then carries a "-- +ptah check kind=rounded-values" for each such column,
which migrations up evaluates on the database the file runs on. Removing a
time zone or offset is likewise refused while the column holds a non-NULL
value, with a check of kind time-zone-loss in each affected direction.
--allow-value-rounding writes the file without reading the rows, and with a
note in place of each check; it permits both rounding and time-zone loss.

An engine whose provider declares a native migration format, such as the JSON
commands of a document database, has its files written by the provider in
that format, byte for byte: NNNNNNNNNN_name.up.<format> and
NNNNNNNNNN_name.down.<format>. --migration-format names the format when the
engine declares several. Such a file holds only what the provider writes, so
--check-destructive, --report, --shadow-db and --qualifier are refused with it,
and a unit the provider cannot write stops the run with its reason.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return destructiveRefusal(migrateGenerateCommand(cmd, args))
		},
	}

	flags := cmd.Flags()
	flags.StringArray(generateRootDirFlag, nil, "Root directory to scan for Go entities (repeatable; multiple roots merge into one composite schema; defaults to ./)")
	flags.StringArray(generateSchemaFileFlag, nil, "SQL, YAML, HCL, DBML, or OCI desired-schema source (repeatable; combines with other sources)")
	flags.String(generateSchemaCmdFlag, "", `External program whose stdout is the desired schema; run without a shell, split on whitespace. Example: "go run ./loader"`)
	flags.String(generateSchemaFormatFlag, "sql", "Format of the --schema-cmd output: sql, hcl, or yaml")
	flags.String(generateDBURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	flags.String(generateMigrationsDirFlag, "", "Directory containing existing migrations and receiving generated files (required)")
	flags.String(generateNameFlag, "migration", "Migration name")
	flags.String(generateShadowDBFlag, "", "Shadow database URL used to verify generated migrations before writing files")
	flags.Bool(generateReplayFlag, false, "Derive the current state by replaying --migrations-dir on the --dev-url database instead of introspecting --db-url")
	flags.String(generateDevURLFlag, "", "Disposable dev database URL the migration directory is replayed on with --replay; it is reset destructively")
	flags.String("atlas-env", "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	flags.String(generateDirFormatFlag, string(migrationfile.DirFormatAuto), "Migration directory format used by --replay: auto, ptah, or atlas")
	flags.String(generateQualifierFlag, "", "Qualify every object in the generated statements with a custom schema qualifier (single-schema plans only)")
	flags.String(generateMigrationFormatFlag, "",
		"Native migration format the provider writes the files in, such as mongodb.json; needed only when the engine declares several. "+
			"Empty writes the engine's one format, or SQL for an engine that declares none")
	flags.Bool(generateCheckDestructiveFlag, false, "Fail when generated migration SQL contains destructive statements")
	flags.Bool(generateAllowDestructiveFlag, false, "Allow destructive statements when --check-destructive is set")
	flags.String(generateReportFormatFlag, "", `Safety report format next to the migration files: "", html, or json`)
	dbcli.RegisterPlainHTTPFlagValue(flags)
	flags.String(dbcli.ConfigFlagName, "", dbcli.ConfigFlagUsage())
	flags.String(dbcli.ConnectTimeoutFlagName, dbcli.DefaultConnectTimeout.String(), "Initial database connection timeout")
	dbcli.RegisterProjectEnvFlag(flags)
	flags.String(dbcli.SchemasFlagName, "",
		"Comma-separated schemas to introspect where the engine has them, or YDB directories relative to the database root. "+
			"Empty uses the project's schemas, else lets the URL decide: a URL pinning search_path is read at that schema, "+
			"one pinning none across every schema, and a YDB URL across every directory. "+dbcli.SchemasURLLimit+dbcli.SchemasQuoting,
	)
	dbcli.RefuseEmptySchemasEnv(flags, dbcli.SchemasFlagName, "use the project's schemas, else let the URL decide")
	flags.StringArray(dbcli.IgnoreExtensionFlagName, nil,
		"Database extension the comparison must leave alone, neither created nor dropped (repeatable; adds to the defaults)")
	flags.StringArray(generateExcludeFlag, nil, "Schema objects to exclude from the generated migration (Atlas-style selectors)")
	flags.StringArray(generateIncludeFlag, nil,
		"Schema objects the generated migration may change, applied after --exclude; it neither creates nor drops anything else (Atlas-style selectors)")
	dbcli.RefuseEmptyListEnv(flags, dbcli.IgnoreExtensionFlagName, dbcli.OmittedIgnoreExtension)
	dbcli.RefuseEmptyListEnv(flags, generateExcludeFlag, dbcli.OmittedExclude)
	dbcli.RefuseEmptyListEnv(flags, generateIncludeFlag, dbcli.OmittedInclude)
	dbcli.RegisterExternalSchemaOptInFlag(flags)
	dbcli.RegisterSchemaCommandTimeout(flags)
	dbcli.RegisterReplayFlags(flags, new(dbcli.ReplayFlags))
	dbcli.RegisterMigrationsSchemaFlag(flags, new(string))
	dbcli.RegisterMigrationsTableFlag(flags, new(string))
	dbcli.RegisterRevisionTableFormatFlag(flags, new(string))
	dbcli.RegisterShadowMigrationsEngineFlag(flags, new(string))
	tablerebuild.Register(cmd)
	movedtables.Register(cmd)
	checkscan.Register(cmd)
	valuerounding.Register(cmd)
	secretrotation.Register(cmd)

	cmdutil.ConfigureCommand(cmd)
	return cmd
}

// comparisonScope is what narrows the comparison `migrations generate` makes.
type comparisonScope struct {
	// ignoreExtensions names the extensions the comparison leaves alone.
	ignoreExtensions []string
	// exclude holds the project's exclude list and the flag's together.
	exclude []string
	// excludeSources records where the run read each exclude selector, so a
	// selector that matched nothing is reported under its own source.
	excludeSources atlasfilter.ExcludeSources
	// include holds the positive selection, applied after exclude: the flag's,
	// or else the env's.
	include []string
	// includeSource names the project list behind include when the env supplied
	// it, and is empty when --include did.
	includeSource string
}

// selectIn hands the selectors the scope holds to the generation.
func (s comparisonScope) selectIn(opts *generator.GenerateMigrationOptions) {
	opts.Exclude, opts.ExcludeSources, opts.Include = s.exclude, s.excludeSources, s.include
}

// generateComparisonScope reads the flags that narrow what the comparison
// holds: the extensions it leaves alone, the exclude selectors, which are the
// project's exclude list and the flag's together, with where the run read each
// selector, and the include selectors. A malformed selector is
// refused here, under the scope selections of the run's runtime, before the
// integrity gate or a replay reaches a database. The generator applies the
// selectors to the desired schema, to the read of the target or of the
// replayed directory, and to the shadow verification.
func generateComparisonScope(
	cmd *cobra.Command,
	projectCfg projectconfig.Config,
	selections selectext.Set,
) (comparisonScope, error) {
	ignoreExtensions, err := cmd.Flags().GetStringArray(dbcli.IgnoreExtensionFlagName)
	if err != nil {
		return comparisonScope{}, err
	}
	exclude, err := cmd.Flags().GetStringArray(generateExcludeFlag)
	if err != nil {
		return comparisonScope{}, err
	}
	exclude, excludeSources, err := dbcli.EffectiveExclude(cmd, generateExcludeFlag, exclude, projectCfg, selections)
	if err != nil {
		return comparisonScope{}, err
	}
	if err := atlasfilter.ValidateExcludeSelectors(exclude, selections); err != nil {
		return comparisonScope{}, fmt.Errorf("invalid --%s: %w", generateExcludeFlag, err)
	}
	include, err := cmd.Flags().GetStringArray(generateIncludeFlag)
	if err != nil {
		return comparisonScope{}, err
	}
	include, includeSource, err := dbcli.EffectiveInclude(cmd, generateIncludeFlag, include, projectCfg, selections)
	if err != nil {
		return comparisonScope{}, err
	}
	if err := atlasfilter.ValidateIncludeSelectors(include, selections); err != nil {
		return comparisonScope{}, fmt.Errorf("invalid --%s: %w", generateIncludeFlag, err)
	}
	return comparisonScope{
		ignoreExtensions: ignoreExtensions, exclude: exclude, excludeSources: excludeSources,
		include: include, includeSource: includeSource,
	}, nil
}

// shadowFlags reads the shadow database URL and the engine of the revision
// table its verification writes there, which a shadow database of the
// Replicated engine needs to be a replicated one.
func shadowFlags(cmd *cobra.Command) (url, migrationsEngine string, err error) {
	url, err = cmd.Flags().GetString(generateShadowDBFlag)
	if err != nil {
		return "", "", err
	}
	migrationsEngine, err = cmd.Flags().GetString(dbcli.MigrationsEngineFlagName)
	if err != nil {
		return "", "", err
	}
	return url, migrationsEngine, nil
}

// revisionTables names the bookkeeping tables `migrations up` writes under the
// same settings, so `generate` and its `plan` preview leave them out of the
// comparison. The
// flags and the project file resolve exactly as they do for `migrations up`:
// a plan that read a custom or Atlas-format revision table as an ordinary one
// dropped it, measured on SQLite with `--migrations-table custom_revs` and with
// `--revision-format atlas` (stokaro/ptah#4029).
func revisionTables(cmd *cobra.Command, projectCfg projectconfig.Config) (revisiontable.Tables, error) {
	schema, err := cmd.Flags().GetString(dbcli.MigrationsSchemaFlagName)
	if err != nil {
		return revisiontable.Tables{}, err
	}
	schema = dbcli.EffectiveString(cmd, dbcli.MigrationsSchemaFlagName, schema, projectCfg.StringValue(projectconfig.StringMigrationRevisionsSchema))
	table, err := cmd.Flags().GetString(dbcli.MigrationsTableFlagName)
	if err != nil {
		return revisiontable.Tables{}, err
	}
	format, err := cmd.Flags().GetString(dbcli.RevisionTableFormatFlagName)
	if err != nil {
		return revisiontable.Tables{}, err
	}
	table = dbcli.EffectiveString(cmd, dbcli.MigrationsTableFlagName, table,
		projectCfg.StringValue(projectconfig.StringMigrationRevisionsTable))
	format = dbcli.EffectiveString(cmd, dbcli.RevisionTableFormatFlagName, format,
		projectCfg.StringValue(projectconfig.StringMigrationRevisionFormat))
	parsed, err := migrateflags.ParseRevisionTableFormat(format)
	if err != nil {
		return revisiontable.Tables{}, err
	}
	return revisiontable.ConfiguredIn(string(parsed), schema, table), nil
}

// validateGenerateReplayMode rejects the target database URL in --replay mode,
// so the two current-state sources can never silently mix.
func validateGenerateReplayMode(cmd *cobra.Command) error {
	if cmdflags.SetOnCommandLine(cmd.Flags(), generateDBURLFlag) {
		return fmt.Errorf("--%s cannot be combined with --%s: the current state is derived by replaying the migration directory on --%s",
			generateDBURLFlag, generateReplayFlag, generateDevURLFlag)
	}
	return nil
}

// validateGenerateIntrospectMode rejects replay-only flags outside --replay
// mode.
func validateGenerateIntrospectMode(cmd *cobra.Command) error {
	for _, flag := range []string{generateDevURLFlag, generateDirFormatFlag, "atlas-env"} {
		if cmdflags.SetOnCommandLine(cmd.Flags(), flag) {
			return fmt.Errorf("--%s requires --%s", flag, generateReplayFlag)
		}
	}
	return nil
}

// validateGenerateMode checks the flags of the current-state source the run
// reads: a replay on the dev database (--replay), or the target database.
func validateGenerateMode(cmd *cobra.Command, projectCfg projectconfig.Config, devURL, dbURL string) error {
	replay, err := cmd.Flags().GetBool(generateReplayFlag)
	if err != nil {
		return err
	}
	if replay {
		if err := validateGenerateReplayMode(cmd); err != nil {
			return err
		}
		if strings.TrimSpace(devURL) == "" {
			return dbcli.MissingProjectValue(projectCfg, fmt.Errorf("--%s is required with --%s", generateDevURLFlag, generateReplayFlag))
		}
		return nil
	}
	if err := validateGenerateIntrospectMode(cmd); err != nil {
		return err
	}
	if dbURL == "" {
		return dbcli.MissingProjectValue(projectCfg, fmt.Errorf("database URL is required"))
	}
	return nil
}

type generatePriorMigrationOptions struct {
	migrationsDir string
	dirFormat     string
	shadowDB      string
	replay        bool
	policy        migrationintegrity.Policy
}

func captureGeneratePriorMigrations(
	ctx context.Context,
	notice io.Writer,
	opts generatePriorMigrationOptions,
) (fs.FS, migrationfile.DirFormat, error) {
	dirFormat := migrationfile.DirFormatPtah
	if opts.replay {
		parsed, err := migrationfile.ParseDirFormat(opts.dirFormat)
		if err != nil {
			return nil, "", err
		}
		dirFormat = parsed
	}
	if opts.replay || strings.TrimSpace(opts.shadowDB) == "" {
		return nil, dirFormat, nil
	}
	priorSnapshot, err := recoverAndCaptureGeneratePriorMigrations(
		ctx,
		notice,
		opts.migrationsDir,
		dirFormat,
		opts.policy,
	)
	return priorSnapshot, dirFormat, err
}

// recoverAndCaptureGeneratePriorMigrations settles an interrupted publication
// and captures the authorized snapshot under one directory lock.
//
// The order is the whole point, and it is the same order the replay path holds
// under its own lock. An interrupted publication leaves artifacts the recorded
// checksum does not cover, so a gate that ran first would refuse a directory
// the recovery journal was about to settle — and would refuse it on every
// retry, because the journal is only ever processed further along the run that
// the refusal ends. Recovery first, then a snapshot of what recovery left, then
// the gate over exactly those bytes.
func recoverAndCaptureGeneratePriorMigrations(
	ctx context.Context,
	notice io.Writer,
	migrationsDir string,
	dirFormat migrationfile.DirFormat,
	policy migrationintegrity.Policy,
) (fs.FS, error) {
	var priorSnapshot fs.FS
	err := migrationwrite.WithMigrationDirectoryLock(ctx, migrationsDir, 0, func(context.Context) error {
		if err := migrationwrite.RecoverPendingPublicationLocked(migrationsDir); err != nil {
			return fmt.Errorf("recover migration publication before shadow verification: %w", err)
		}
		captured, captureErr := captureAndAuthorizeGeneratePriorMigrations(
			ctx,
			notice,
			migrationsDir,
			dirFormat,
			policy,
		)
		priorSnapshot = captured
		return captureErr
	})
	return priorSnapshot, err
}

func captureAndAuthorizeGeneratePriorMigrations(
	ctx context.Context,
	notice io.Writer,
	migrationsDir string,
	dirFormat migrationfile.DirFormat,
	policy migrationintegrity.Policy,
) (fs.FS, error) {
	priorSnapshot, err := migrationsnapshot.CaptureDirectory(migrationsDir)
	if err != nil {
		return nil, fmt.Errorf("capture migration directory before replay: %w", err)
	}
	if _, err := migrationintegrity.GateWithPolicy(
		ctx, notice, priorSnapshot, dirFormat, policy, migrationintegrity.Options{},
	); err != nil {
		return nil, err
	}
	return priorSnapshot, nil
}

// generateReplayOptions carries what the locked replay path needs beyond the
// generator options it plans with.
type generateReplayOptions struct {
	atlasEnv       string
	migrationsDir  string
	devURL         string
	dirFormat      migrationfile.DirFormat
	connectTimeout time.Duration
	policy         migrationintegrity.Policy
	// loadDesired reads the desired schema in the dialect the dev server
	// reports.
	loadDesired func(catalog.ServerInfo) (*schemamodel.Database, error)
	// loadShadowDesired reads the desired schema the shadow verification
	// compares with, given the address the plan was made against.
	loadShadowDesired func(catalog.ServerInfo) (*schemamodel.Database, error)
}

// planAgainstTarget reads the desired schema in the target database's dialect.
// Only the connection uses connectTimeout. Planning and publication use the
// command context because either can take longer than the connection budget.
func planAgainstTarget(
	ctx context.Context,
	generateOpts generator.GenerateMigrationOptions,
	targetURL string,
	connectTimeout time.Duration,
	loadDesired, loadShadowDesired func(catalog.ServerInfo) (*schemamodel.Database, error),
) (*generator.MigrationPlan, error) {
	connectCtx, cancelConnect := dbcli.ConnectContext(ctx, connectTimeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, targetURL)
	cancelConnect()
	if err != nil {
		return nil, fmt.Errorf("error connecting to database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)
	generateOpts.Generated, err = loadDesired(conn.Info())
	if err != nil {
		return nil, err
	}
	generateOpts.ShadowGenerated, err = loadShadowDesired(conn.Info())
	if err != nil {
		return nil, err
	}
	generateOpts.DBConn = conn
	return generator.PlanMigration(ctx, generateOpts)
}

func planGeneratedMigrationByReplay(
	cmd *cobra.Command,
	generateOpts generator.GenerateMigrationOptions,
	opts generateReplayOptions,
) (*generator.MigrationPlan, error) {
	var plan *generator.MigrationPlan
	err := withReplayedPlan(cmd, opts, func(lockedCtx context.Context, replayConn *dbschema.DatabaseConnection, baseline devclean.Baseline, priorMigrations fs.FS) error {
		replayOpts := generateOpts
		environment := baseline.Environment()
		replayOpts.EnvironmentExtensions, replayOpts.EnvironmentPublications = environment.Extensions, environment.Publications
		desired, err := opts.loadDesired(replayConn.Info())
		if err != nil {
			return err
		}
		// A name the desired schema writes without a schema is placed
		// where the dev database resolves it, and the migration names
		// that schema, as `ptah-compat migrate diff` writes it.
		replayOpts.Generated, err = schemacompare.PlaceUnqualifiedNames(replayConn.Info(), desired)
		if err != nil {
			return err
		}
		replayOpts.ShadowGenerated, err = opts.loadShadowDesired(replayConn.Info())
		if err != nil {
			return err
		}
		replayOpts.DBConn = replayConn
		replayOpts.CompareOptions = replayedCompareOptions(generateOpts.CompareOptions)
		replayOpts.PriorMigrationsFS = priorMigrations
		var planErr error
		// The replayed directory is read with the schema of every
		// object on a realm-scoped dev URL, so a drop names its
		// schema as a placed creation does; see [readscope.Qualified].
		// It is a database the run built, so a MySQL routine holding
		// the replay session's sql_mode states none; see
		// [readscope.Built].
		plan, planErr = generator.PlanMigration(readscope.Built(readscope.Qualified(lockedCtx)), replayOpts)
		return planErr
	})
	return plan, err
}

// withReplayedPlan holds the same directory lock for preview and generation.
// Both recover interrupted writes and verify a single snapshot before
// connecting. The connection timeout starts only after acquiring the lock.
func withReplayedPlan(cmd *cobra.Command, opts generateReplayOptions,
	visit func(context.Context, *dbschema.DatabaseConnection, devclean.Baseline, fs.FS) error,
) error {
	return migrationwrite.WithMigrationDirectoryLock(
		cmd.Context(),
		opts.migrationsDir,
		0,
		func(lockedCtx context.Context) error {
			if err := migrationwrite.RecoverPendingPublicationLocked(opts.migrationsDir); err != nil {
				return fmt.Errorf("recover migration publication before replay: %w", err)
			}
			priorMigrations, err := captureAndAuthorizeGeneratePriorMigrations(
				lockedCtx,
				cmd.ErrOrStderr(),
				opts.migrationsDir,
				opts.dirFormat,
				opts.policy,
			)
			if err != nil {
				return err
			}
			connectCtx, cancelConnect := dbcli.ConnectContext(lockedCtx, opts.connectTimeout)
			defer cancelConnect()
			devConn, connectErr := dbschema.ConnectToDatabase(connectCtx, opts.devURL)
			if connectErr != nil {
				return fmt.Errorf("connect to --%s: %w", generateDevURLFlag, connectErr)
			}
			defer dbschema.CloseAndWarn(devConn)
			return migrationreplay.WithReplayedSnapshot(
				lockedCtx,
				devConn,
				priorMigrations,
				opts.dirFormat,
				func(replayConn *dbschema.DatabaseConnection, baseline devclean.Baseline) error {
					return visit(migrationstate.WithReplay(lockedCtx, replayConn, baseline), replayConn, baseline, priorMigrations)
				}, migrationreplay.AtlasEnv(opts.atlasEnv),
			)
		},
	)
}

// generateVariables are the `PTAH_*` variables generate owns, resolved
// together before any early return so a malformed value fails every generate
// and not only the one that would have read it.
type generateVariables struct {
	integrity migrationintegrity.Policy
	// devServerDisposable is what [devdocker.DisposableServerDeclared]
	// resolved; only a --replay run reads it, for the dev database.
	devServerDisposable bool
	// replay is what the replay guard is asked for the databases of the run.
	replay dbcli.ReplayFlags
}

// resolveGenerateVariables resolves them, and attaches to cmd's context the
// answers the replay flags parsed. The PTAH_TRUST_REPLAY_SQL binding of
// --trust-replay-sql has already validated that variable.
func resolveGenerateVariables(cmd *cobra.Command) (generateVariables, error) {
	integrity, err := migrationintegrity.Resolve()
	if err != nil {
		return generateVariables{}, err
	}
	disposable, err := devdocker.DisposableServerDeclared()
	if err != nil {
		return generateVariables{}, err
	}
	replay, err := dbcli.ReplayFlagsOf(cmd)
	if err != nil {
		return generateVariables{}, err
	}
	if err := replay.Attach(cmd); err != nil {
		return generateVariables{}, err
	}
	return generateVariables{integrity: integrity, devServerDisposable: disposable, replay: replay}, nil
}

// generateDatabases are the dev and shadow URLs a generate connects with.
type generateDatabases struct {
	devURL, shadowDB string
	// release removes what was provisioned, shadow first.
	release func()
}

// resolveGenerateDatabases provisions a `docker://` dev and shadow database and
// passes any other URL through, recording the dev server as the run's own when
// the operator declared it disposable. The shadow server is never recorded; see
// [dbcli.ResolveShadowDB]. On a failed second resolution the first is released
// before returning.
func resolveGenerateDatabases(
	ctx context.Context,
	devURL, shadowDB string,
	devServerDisposable bool,
) (generateDatabases, error) {
	resolvedDevURL, releaseDev, err := devdocker.Resolve(ctx, devURL, devdocker.Options{
		DeclaredDisposable: devServerDisposable,
	})
	if err != nil {
		return generateDatabases{}, err
	}
	resolvedShadowDB, releaseShadow, err := dbcli.ResolveShadowDB(ctx, shadowDB)
	if err != nil {
		releaseDev()
		return generateDatabases{}, err
	}
	return generateDatabases{
		devURL:   resolvedDevURL,
		shadowDB: resolvedShadowDB,
		release: func() {
			releaseShadow()
			releaseDev()
		},
	}, nil
}

// destructiveRefusal names the flag that allows the destructive statements
// --check-destructive found, where the generator's refusal names its option.
// Any other error is returned as it is.
func destructiveRefusal(err error) error {
	var destructive *generator.DestructiveStatementsError
	if !errors.As(err, &destructive) {
		return err
	}
	return refuseDestructive(generateCheckDestructiveFlag, generateAllowDestructiveFlag, destructive)
}

// refuseDestructive words the refusal of the destructive statements the
// command's check flag found: the check flag, the flag that allows them, and
// the first statement, why it is destructive and how many more there are.
// migrations generate and migrations plan refuse in these words, so a script
// that reads one refusal reads the other.
func refuseDestructive(checkFlag, allowFlag string, destructive *generator.DestructiveStatementsError) error {
	return fmt.Errorf("the generated migration holds destructive statements, and --%s refuses them; "+
		"rerun with --%s after review: %s", checkFlag, allowFlag, destructive.Summary())
}

func resolveGenerateOutputDir(migrationsDir string, projectCfg projectconfig.Config) (string, error) {
	if migrationsDir == "" {
		return "", dbcli.MissingProjectValue(projectCfg, fmt.Errorf("migrations directory is required"))
	}
	migrationsDir, err := pathguard.ResolveCLIPath(migrationsDir)
	if err != nil {
		return "", fmt.Errorf("invalid migrations directory: %w", err)
	}
	return migrationsDir, nil
}

func generateSourcePaths(cmd *cobra.Command) (rootDirs, schemaFiles []string, err error) {
	rootDirs, err = cmd.Flags().GetStringArray(generateRootDirFlag)
	if err != nil {
		return nil, nil, err
	}
	schemaFiles, err = cmd.Flags().GetStringArray(generateSchemaFileFlag)
	return rootDirs, schemaFiles, err
}

//nolint:gocognit,gocyclo // Validation and generation share resolved directory and dev database options.
func migrateGenerateCommand(cmd *cobra.Command, _ []string) error {
	variables, err := resolveGenerateVariables(cmd)
	if err != nil {
		return err
	}
	integrityPolicy := variables.integrity
	rootDirs, schemaFiles, err := generateSourcePaths(cmd)
	if err != nil {
		return err
	}
	schemaCmd, err := cmd.Flags().GetString(generateSchemaCmdFlag)
	if err != nil {
		return err
	}
	schemaFormat, err := cmd.Flags().GetString(generateSchemaFormatFlag)
	if err != nil {
		return err
	}
	dbURL, err := cmd.Flags().GetString(generateDBURLFlag)
	if err != nil {
		return err
	}
	replay, err := cmd.Flags().GetBool(generateReplayFlag)
	if err != nil {
		return err
	}
	devURL, err := cmd.Flags().GetString(generateDevURLFlag)
	if err != nil {
		return err
	}
	migrationsDir, err := cmd.Flags().GetString(generateMigrationsDirFlag)
	if err != nil {
		return err
	}
	name, err := generateMigrationName(cmd)
	if err != nil {
		return err
	}
	shadowDB, shadowMigrationsEngine, err := shadowFlags(cmd)
	if err != nil {
		return err
	}
	configPath, err := cmd.Flags().GetString(dbcli.ConfigFlagName)
	if err != nil {
		return err
	}
	explicitTargetURL := dbURL
	if replay {
		explicitTargetURL = devURL
	}
	if err := sqlitevirtual.ValidateExplicitURLToggle(explicitTargetURL); err != nil {
		return err
	}
	projectCfg, err := dbcli.LoadProjectConfig(cmd, configPath)
	if err != nil {
		return err
	}
	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, schemaCmd, schemaFormat, projectCfg)
	if err != nil {
		return err
	}

	dbURL = dbcli.EffectiveString(cmd, generateDBURLFlag, dbURL, projectCfg.StringValue(projectconfig.StringDatabaseURL))
	migrationsDir, err = dbcli.EffectiveMigrationDir(cmd, generateMigrationsDirFlag, migrationsDir, projectCfg)
	if err != nil {
		return err
	}
	if replay {
		dbURL = ""
		devURL = dbcli.EffectiveString(cmd, generateDevURLFlag, devURL, projectCfg.StringValue(projectconfig.StringDevURL))
	} else {
		devURL = ""
		shadowDB = dbcli.EffectiveString(cmd, generateShadowDBFlag, shadowDB, projectCfg.StringValue(projectconfig.StringDevURL))
	}
	revisionTables, err := revisionTables(cmd, projectCfg)
	if err != nil {
		return err
	}
	safetyFlags, err := generateSafetyFlags(cmd)
	if err != nil {
		return err
	}
	diffPolicy, err := generateDiffPolicy(cmd, projectCfg)
	if err != nil {
		return err
	}
	// The labeled diff blocks apply once the planner knows the dialect; see
	// [schemacompare.WithProjectDiffPolicy].
	cmd.SetContext(schemacompare.WithProjectDiffPolicy(cmd.Context(), atlasschema.ProjectDiffPolicy(projectCfg)))
	connectTimeoutValue, err := generateTimeoutValue(cmd, projectCfg.StringValue(projectconfig.StringMigrationConnectTimeout))
	if err != nil {
		return err
	}
	atlasEnv, err := cmd.Flags().GetString("atlas-env")
	if err != nil {
		return err
	}
	atlasEnv = dbcli.EffectiveString(cmd, "atlas-env", atlasEnv, projectCfg.StringValue(projectconfig.StringEnvName))
	dirFormatValue, err := cmd.Flags().GetString(generateDirFormatFlag)
	if err != nil {
		return err
	}
	qualifierValue, err := cmd.Flags().GetString(generateQualifierFlag)
	if err != nil {
		return err
	}
	migrationFormat, err := cmd.Flags().GetString(generateMigrationFormatFlag)
	if err != nil {
		return err
	}
	schemasValue, err := cmd.Flags().GetString(dbcli.SchemasFlagName)
	if err != nil {
		return err
	}

	// Early qualifier syntax validation; the generator re-validates the
	// single-schema scope and dialect support once the dialect is known.
	if _, err := migrationwrite.ParseQualifier(qualifierValue); err != nil {
		return err
	}
	if err := validateGenerateMode(cmd, projectCfg, devURL, dbURL); err != nil {
		return err
	}
	if err := variables.replay.RequireDatabase(generateShadowDBFlag+" or --"+generateDevURLFlag, devURL, shadowDB); err != nil {
		return err
	}

	targetURL, flag := dbURL, "--db-url"
	if replay {
		targetURL, flag = devURL, "--dev-url"
	}
	dialect, err := providerurl.DialectFromFlag(cmd.Context(), targetURL, flag)
	if err != nil {
		return err
	}
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return err
	}
	// A dev URL names its engine before Docker starts the server.
	runtime, err := engineruntime.Resolve(cmd.Context(), engineruntime.DatabaseURL(dbURL), engineruntime.DevURL(devURL))
	if err != nil {
		return err
	}
	scope, err := generateComparisonScope(cmd, projectCfg, runtime.Selections())
	if err != nil {
		return err
	}
	migrationsDir, err = resolveGenerateOutputDir(migrationsDir, projectCfg)
	if err != nil {
		return err
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(connectTimeoutValue)
	if err != nil {
		return err
	}
	schemas, err := dbcli.EffectiveSchemas(cmd, schemasValue, projectCfg.SchemasValue(), targetURL)
	if err != nil {
		return err
	}

	if err := validateGenerateTarget(cmd.Context(), targetURL, dialect, migrationFormat, schemas); err != nil {
		return err
	}
	priorMigrations, dirFormat, err := captureGeneratePriorMigrations(
		cmd.Context(),
		cmd.ErrOrStderr(),
		generatePriorMigrationOptions{
			migrationsDir: migrationsDir,
			dirFormat:     dirFormatValue,
			shadowDB:      shadowDB,
			replay:        replay,
			policy:        integrityPolicy,
		},
	)
	if err != nil {
		return err
	}

	// The desired schema is read once a connection says which dialect the
	// server speaks, and after the integrity gate, which refuses a drifted
	// directory before any database is reached (stokaro/ptah#3952).
	inputs, err := generateInputs(cmd, projectCfg, runtime, rootDirs, schemaFiles, commands)
	if err != nil {
		return err
	}
	// Provision only after flag validation. Planning and replay need the
	// resolved connection URLs, including any shadow database.
	databases, err := resolveGenerateDatabases(cmd.Context(), devURL, shadowDB, variables.devServerDisposable)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer databases.release()
	devURL, shadowDB = databases.devURL, databases.shadowDB
	if replay {
		targetURL = devURL
	}
	loadDesired, loadShadowDesired := desiredLoaders(cmd, runtime, inputs, shadowDB)

	generateOpts := generator.GenerateMigrationOptions{
		Runtime:                runtime,
		CompareOptions:         dbcli.CompareOptionsIgnoringExtensions(cmd, scope.ignoreExtensions, projectCfg, nil),
		DatabaseURL:            targetURL,
		MigrationName:          name,
		OutputDir:              migrationsDir,
		Schemas:                schemas,
		RevisionTables:         revisionTables.Names,
		RevisionTableSchemas:   revisionTables.Schemas,
		CheckDestructive:       safetyFlags.checkDestructive,
		AllowDestructive:       safetyFlags.allowDestructive,
		ReportFormat:           safetyFlags.reportFormat,
		ShadowDatabaseURL:      shadowDB,
		ShadowTrust:            dbcli.ShadowReplayTrust(cmd.Context()),
		ShadowMigrationsEngine: shadowMigrationsEngine,
		PriorMigrationsFS:      priorMigrations,
		SchemaQualifier:        qualifierValue,
		MigrationFormat:        migrationFormat,
		DiffPolicy:             diffPolicy,
		Diagnostics:            cmd.ErrOrStderr(),
	}
	scope.selectIn(&generateOpts)
	outcome := &generateOutcome{current: "the database"}
	if err := outcome.follow(&generateOpts); err != nil {
		return err
	}
	var plan *generator.MigrationPlan
	if replay {
		outcome.current = "the replayed migration directory"
		plan, err = planGeneratedMigrationByReplay(cmd, generateOpts, generateReplayOptions{
			atlasEnv:          atlasEnv,
			migrationsDir:     migrationsDir,
			devURL:            devURL,
			dirFormat:         dirFormat,
			connectTimeout:    connectTimeout,
			policy:            integrityPolicy,
			loadDesired:       loadDesired,
			loadShadowDesired: loadShadowDesired,
		})
	} else {
		plan, err = planAgainstTarget(cmd.Context(), generateOpts, targetURL, connectTimeout, loadDesired, loadShadowDesired)
	}
	// A replay can fail during cleanup even if it produced a plan. Always
	// release the directory handle, including on a layout refusal.
	if plan != nil {
		defer plan.Close()
	}
	var files *generator.MigrationFiles
	if err == nil && plan != nil {
		files, err = publishGeneratedPlan(cmd.Context(), migrationsDir, plan)
	}
	return outcome.report(cmd, targetURL, name, files, dbcli.NameEmptySelection(err, scope.includeSource))
}

// A no-op comparison can read either layout. Only publication needs a
// directory that accepts Ptah pairs. WriteFilesContext rechecks the planned
// directory contents under the lock before writing.
func publishGeneratedPlan(ctx context.Context, dir string, plan *generator.MigrationPlan) (*generator.MigrationFiles, error) {
	if _, err := migrateops.AppendFormat(dir, migrationfile.DirFormatPtah); err != nil {
		return nil, err
	}
	return plan.WriteFilesContext(ctx)
}

func generateMigrationName(cmd *cobra.Command) (string, error) {
	name, err := cmd.Flags().GetString(generateNameFlag)
	if err != nil {
		return "", err
	}
	return name, migrationname.ValidatePairedDescription(name)
}

// generateOutcome collects what the comparison withheld during one generate
// and reports the run.
type generateOutcome struct {
	// current names the side the comparison read: the target, or in a replay
	// the replayed directory.
	current   string
	undecided schemadiff.Diagnostics
	// notPlanned are the differences the files leave as they are.
	notPlanned []string
}

// follow has the run of opts report to o, and reads whether the run is to change
// the order of an enum.
func (o *generateOutcome) follow(opts *generator.GenerateMigrationOptions) error {
	opts.OnUndecided, opts.OnNotPlanned = o.collect, o.leave
	return enumrebuild.RequestReorder(opts.CompareOptions)
}

// leave is [generator.GenerateMigrationOptions.OnNotPlanned].
func (o *generateOutcome) leave(reasons []string) {
	o.notPlanned = slices.Clone(reasons)
}

// collect is [generator.GenerateMigrationOptions.OnUndecided].
func (o *generateOutcome) collect(objects schemadiff.Diagnostics) {
	o.undecided = objects.Clone()
}

// report explains each withheld object once planning is over, whether or not
// it succeeded, and then says what the run produced.
func (o *generateOutcome) report(
	cmd *cobra.Command,
	targetURL, name string,
	files *generator.MigrationFiles,
	err error,
) error {
	undecidednote.Report(cmd.Context(), cmd.ErrOrStderr(), o.undecided, o.current, "the desired schema")
	if notes, ok := errors.AsType[*generator.NotesOnlyError](err); ok {
		fmt.Fprintln(cmd.OutOrStdout(), strings.Join(notes.Notes, "\n"))
		fmt.Fprintln(cmd.OutOrStdout(), "No statements planned, but the plan holds the notes above, so the schema is not synced.")
		return nil
	}
	if err != nil {
		return err
	}
	if files == nil {
		reportNothingToGenerate(cmd.OutOrStdout(), targetURL, o.undecided, len(o.notPlanned))
		return nil
	}
	stem := migrationname.PairedDescription(name)
	if stem != strings.ReplaceAll(name, " ", "_") {
		fmt.Fprintf(cmd.ErrOrStderr(), "warning: migration name %q is written as %q in file names\n", name, stem)
	}
	reportGeneratedMigrationFiles(cmd.OutOrStdout(), targetURL, files)
	return nil
}

// reportNothingToGenerate names the outcome this command has most often.
//
// A nil file set is the no-change case -- the generator returns it where the
// comparison found nothing, calling it a successful no-op -- and saying nothing
// about it made a success indistinguishable from a command that never ran. Every
// neighbouring verb says something for the same state: `schema apply --dry-run`
// answers `Schema is synced, no changes to be made.` and `migrations plan`
// answers that it has no executable statements (stokaro/ptah#2083).
//
// It says the schema is synced only when the comparison withheld nothing and the
// plan left no difference as it is. With an undecided object the read did not
// look at something the desired schema declares, and "synced" would claim a check
// that did not run. notPlanned counts the differences left, which a warning
// above has named.
func reportNothingToGenerate(out io.Writer, targetURL string, undecided schemadiff.Diagnostics, notPlanned int) {
	if !undecided.Empty() {
		fmt.Fprintf(out, "No migration files generated for %s, but %s.\n",
			dburldisplay.Format(targetURL), undecidednote.Summary(undecided))
		return
	}
	if notPlanned > 0 {
		fmt.Fprintf(out, "No migration files generated for %s, but the schema is not synced: see the warnings above.\n",
			dburldisplay.Format(targetURL))
		return
	}
	fmt.Fprintf(out, "Schema is synced with %s, no migration files generated.\n",
		dburldisplay.Format(targetURL))
}

func reportGeneratedMigrationFiles(out io.Writer, targetURL string, files *generator.MigrationFiles) {
	fmt.Fprintf(out, "Generated migration files for %s:\n", dburldisplay.Format(targetURL))
	for _, pair := range files.Files {
		fmt.Fprintf(out, "UP:   %s\n", pair.UpFile)
		fmt.Fprintf(out, "DOWN: %s\n", pair.DownFile)
		if pair.ReportFile != "" {
			fmt.Fprintf(out, "REPORT: %s\n", pair.ReportFile)
		}
	}
}

// desiredLoaders returns the loader of the desired schema bound to a
// database URL, and the loader of the desired schema the shadow verification
// compares with, given the URL the plan was made against.
func desiredLoaders(
	cmd *cobra.Command,
	runtime *engine.Runtime,
	inputs schemaload.Options,
	shadowDB string,
) (load, loadShadow func(catalog.ServerInfo) (*schemamodel.Database, error)) {
	load = func(info catalog.ServerInfo) (*schemamodel.Database, error) {
		return schemaload.LoadContext(cmd.Context(), inputs.ForServer(info))
	}
	loadShadow = func(info catalog.ServerInfo) (*schemamodel.Database, error) {
		// A separate provider context has its own address. Do not copy
		// connection facts from the database the plan was made against.
		return shadowDesired(cmd.Context(), runtime, info.Dialect, info.URL, shadowDB, func(dialect, address string) (*schemamodel.Database, error) {
			return load(catalog.ServerInfo{Dialect: dialect, URL: address})
		})
	}
	return load, loadShadow
}

func generateInputs(cmd *cobra.Command, cfg projectconfig.Config, owners schemaload.Owners,
	rootDirs, schemaFiles []string, commands []schemasource.Command) (schemaload.Options, error) {
	plainHTTP, err := cmd.Flags().GetBool(dbcli.PlainHTTPFlagName)
	if err != nil {
		return schemaload.Options{}, err
	}
	return dbcli.SchemaSourceOptions(cmd, cfg, dbcli.SchemaInputs{
		RootDirs: rootDirs, SchemaFiles: schemaFiles, Commands: commands, Owners: owners, PlainHTTP: plainHTTP,
	})
}

// generateDiffPolicy maps the project's diff policy, and what the operator
// asked this invocation to plan that a comparison alone would not -- a table
// rebuild, the drop and create of a moved table, the rotation of the secrets named, CHECK additions without their
// scans, and type changes that round stored values without their scans and
// checks -- onto the generator's policy.
func generateDiffPolicy(cmd *cobra.Command, projectCfg projectconfig.Config) (generator.DiffPolicy, error) {
	rebuild, err := tablerebuild.Requested(cmd)
	if err != nil {
		return generator.DiffPolicy{}, err
	}
	rotateSecrets, err := secretrotation.Requested(cmd)
	if err != nil {
		return generator.DiffPolicy{}, err
	}
	skipCheckScan, err := checkscan.Requested(cmd)
	if err != nil {
		return generator.DiffPolicy{}, err
	}
	allowValueRounding, err := valuerounding.Requested(cmd)
	if err != nil {
		return generator.DiffPolicy{}, err
	}
	recreateMoved, err := movedtables.Requested(cmd)
	if err != nil {
		return generator.DiffPolicy{}, err
	}
	return generator.DiffPolicy{
		SkipChangeKinds:               projectCfg.Diff.SkipChangeKinds(),
		ConcurrentIndex:               projectCfg.Diff.ConcurrentIndexCreate(),
		ConcurrentIndexCreateDisabled: projectCfg.Diff.ConcurrentIndexCreateDisabled(),
		ConcurrentIndexDrop:           projectCfg.Diff.ConcurrentIndexDrop(),
		OnlineAlter:                   projectCfg.Diff.OnlineAlterRequested(),
		NotNullLockSafe:               projectCfg.Diff.Postgres.NotNullLockSafe.Value,
		MaterializedLockSafe:          projectCfg.Diff.Postgres.MaterializedLockSafe.Value,
		Clauses:                       projectCfg.Diff.StatementClauses(),

		AllowTableRebuild:    rebuild,
		RecreateMovedTables:  recreateMoved,
		SkipCheckScan:        skipCheckScan,
		AllowValueRounding:   allowValueRounding,
		ValueRoundingRequest: valuerounding.Request,
		RotateSecrets:        rotateSecrets,
	}, nil
}

// replayedCompareOptions is opts for a comparison whose current state the
// replay built on the dev database; see [config.CompareOptions.ReplayedCurrent].
// It copies opts, which the caller keeps.
func replayedCompareOptions(opts *config.CompareOptions) *config.CompareOptions {
	replayed := config.DefaultCompareOptions()
	if opts != nil {
		*replayed = *opts
		replayed.IgnoredExtensions = slices.Clone(opts.IgnoredExtensions)
	}
	replayed.ReplayedCurrent = true
	return replayed
}

type generationSafety struct {
	reportFormat                       string
	checkDestructive, allowDestructive bool
}

func generateSafetyFlags(cmd *cobra.Command) (generationSafety, error) {
	reportFormat, err := cmd.Flags().GetString(generateReportFormatFlag)
	if err != nil {
		return generationSafety{}, err
	}
	if reportFormat, err = flagvalue.Optional(generateReportFormatFlag, reportFormat, "", "html", "json"); err != nil {
		return generationSafety{}, err
	}
	checkDestructive, err := cmd.Flags().GetBool(generateCheckDestructiveFlag)
	if err != nil {
		return generationSafety{}, err
	}
	allowDestructive, err := cmd.Flags().GetBool(generateAllowDestructiveFlag)
	if err != nil {
		return generationSafety{}, err
	}

	return generationSafety{reportFormat: reportFormat, checkDestructive: checkDestructive, allowDestructive: allowDestructive}, nil
}

// validateGenerateTarget checks built-in engines without a connection.
// Executable providers advertise native formats through their schema writer.
func validateGenerateTarget(ctx context.Context, targetURL, dialect, migrationFormat string, schemas []string) error {
	if _, provided := providerurl.Provided(ctx, targetURL); provided {
		return nil
	}
	if _, err := migrationsplit.NativeFormat(dialect, migrationFormat, nil); err != nil {
		return err
	}
	if len(schemas) == 0 || !devdocker.IsURL(targetURL) {
		return nil
	}
	spec, err := devdocker.Parse(targetURL)
	if err != nil {
		return err
	}
	if spec.Dialect == platform.MySQL || spec.Dialect == platform.MariaDB {
		return schemascope.RefuseOutsideNamedDatabase(spec.Database, schemas)
	}
	return nil
}

func generateTimeoutValue(cmd *cobra.Command, configured projectconfig.Value[string]) (string, error) {
	value, err := cmd.Flags().GetString(dbcli.ConnectTimeoutFlagName)
	if err != nil {
		return "", err
	}
	return dbcli.EffectiveString(cmd, dbcli.ConnectTimeoutFlagName, value, configured), nil
}
