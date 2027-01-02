// Package migratebaseline implements "ptah migrations baseline", which records
// existing migration files as already applied in the revision table without
// executing them.
package migratebaseline

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/config"
	"ptah.run/config/projectconfig"
	"ptah.run/core/schemaext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/cli/internal/migratelock"
	"ptah.run/internal/cli/internal/schemaops"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/devreach"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/readscope"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/unmodelednote"
	"ptah.run/internal/urlname"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/safety"
	"ptah.run/migration/shadow"
)

const (
	dbURLFlag       = "db-url"
	migrationsFlag  = "migrations-dir"
	versionFlag     = "version"
	forceFlag       = "force"
	dryRunFlag      = "dry-run"
	shadowDBFlag    = "shadow-db"
	rootDirFlag     = "root-dir"
	dirFormatFlag   = "dir-format"
	atlasEnvFlag    = "atlas-env"
	lockTimeoutFlag = "migration-lock-timeout"
)

type options struct {
	runner              string
	dbURL               string
	migrationsDir       string
	version             string
	force               bool
	dryRun              bool
	shadowDB            string
	replay              dbcli.ReplayFlags
	rootDir             string
	dirFormat           string
	atlasEnv            string
	lockTimeout         string
	lockName            string
	connectTimeout      string
	migrationsSchema    string
	migrationsTable     string
	migrationsEngine    string
	revisionTableFormat string
	schemas             string
}

func NewMigrateBaselineCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "baseline",
		Short: "Record existing migrations as already applied",
		Long: `Record existing migrations as already applied without executing their SQL bodies.

Use this when adopting Ptah on a database whose schema already exists. Generate
the initial migration from an empty scratch database, verify the existing
database matches that migration, then baseline the existing database so future
ptah migrations up runs apply only new migrations.

Before it writes a row, the run verifies that the target holds what the
migrations create. With --shadow-db, the migrations up to the baseline version
are replayed on that disposable database, which is then compared with the
target. Without it, the target is compared with the Ptah-annotated Go entities
under --root-dir, which a directory of SQL migrations does not have: a run whose
entities declare no object is refused, because that comparison would report
every object of the target as removed. --force records the baseline when the
verification fails.

On ClickHouse, --migrations-engine names the revision table's engine on the
target and on the shadow database alike, so a shadow database of the Replicated
engine takes a ReplicatedMergeTree revision table.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return migrateBaselineCommand(cmd, args, &opts)
		},
	}
	registerFlags(cmd, &opts)
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

func registerFlags(cmd *cobra.Command, opts *options) {
	flags := cmd.Flags()
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	flags.StringVar(&opts.migrationsDir, migrationsFlag, "", "Directory containing migration files (required)")
	flags.StringVar(&opts.version, versionFlag, "", "Baseline version. Defaults to the highest version in --migrations-dir")
	flags.BoolVar(&opts.force, forceFlag, false, "Proceed despite existing migration metadata or verification drift")
	flags.BoolVar(&opts.dryRun, dryRunFlag, false, "Preview covered migrations without writing or verifying the target schema. For --shadow-db, only check the connection")
	flags.StringVar(&opts.shadowDB, shadowDBFlag, "", "Disposable shadow database URL used to verify baselined migrations reproduce the target schema")
	dbcli.RegisterShadowReplayFlags(flags, &opts.replay)
	dbcli.RegisterRunnerFlag(flags, &opts.runner)
	flags.StringVar(&opts.rootDir, rootDirFlag, "./", "Directory of the Ptah-annotated Go entities the target is compared with when --shadow-db is not set; "+
		"a run whose entities declare no object is refused")
	flags.StringVar(&opts.dirFormat, dirFormatFlag, string(migrationfile.DirFormatAuto), "Migration directory format: auto, ptah, or atlas")
	flags.StringVar(&opts.atlasEnv, atlasEnvFlag, "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	flags.StringVar(&opts.lockTimeout, lockTimeoutFlag, "", "Timeout for acquiring the session-level migration advisory lock, such as 10s or 2m; "+
		"refused against a dialect that takes no such lock")
	migratelock.RegisterNameFlag(flags, &opts.lockName)
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterMigrationsSchemaFlag(flags, &opts.migrationsSchema)
	dbcli.RegisterMigrationsTableFlag(flags, &opts.migrationsTable)
	dbcli.RegisterMigrationsEngineFlag(flags, &opts.migrationsEngine)
	dbcli.RegisterRevisionTableFormatFlag(flags, &opts.revisionTableFormat)
	flags.StringVar(&opts.schemas, dbcli.SchemasFlagName, "",
		"Comma-separated database schemas to verify: PostgreSQL-family and SQL Server schemas, "+
			"or YDB directories relative to the database root. Empty reads each connection's default schema "+
			"with --shadow-db, and without it what ptah schema compare reads. "+dbcli.SchemasURLLimit+dbcli.SchemasQuoting,
	)
	dbcli.RefuseEmptySchemasEnv(flags, dbcli.SchemasFlagName,
		"read each connection's default schema with --shadow-db, and without it what ptah schema compare reads")
}

//nolint:gocognit,gocyclo // Keep confirmation and baseline writes beside the version checks.
func migrateBaselineCommand(cmd *cobra.Command, _ []string, opts *options) error {
	// First, because it attaches the replay answers to the context every later
	// step reads.
	if err := opts.replay.Attach(cmd); err != nil {
		return err
	}
	if err := opts.replay.RequireDatabase(shadowDBFlag, opts.shadowDB); err != nil {
		return err
	}
	ctx := cmd.Context()
	integrityPolicy, err := migrationintegrity.Resolve()
	if err != nil {
		return err
	}
	schemas, err := dbcli.ParseSchemasForURLs(opts.schemas, opts.dbURL)
	if err != nil {
		return err
	}

	if opts.dbURL == "" {
		return fmt.Errorf("database URL is required")
	}
	if err := enumrebuild.CheckRequest(); err != nil {
		return err
	}
	// `migrations baseline` reads no project config, so the requests reach it
	// from the command line or the PTAH_MIGRATION_LOCK_* variables only.
	lockRequest := migratelock.Requests{
		Timeout: migratelock.Request{
			Cmd:      cmd,
			FlagName: lockTimeoutFlag,
			DBURL:    opts.dbURL,
		},
		Name: migratelock.NameRequest(cmd, false, opts.dbURL),
	}
	lockName, err := migratelock.ResolveName(lockRequest.Name, opts.lockName)
	if err != nil {
		return err
	}
	if dialect, dialectErr := atlasurl.DialectFromURL(opts.dbURL); dialectErr == nil {
		if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
			return err
		}
	}
	if err := lockRequest.DecideFromURL(); err != nil {
		return err
	}
	if opts.migrationsDir == "" {
		return fmt.Errorf("migrations directory is required")
	}

	dirFormat, err := migrationfile.ParseDirFormat(opts.dirFormat)
	if err != nil {
		return err
	}
	// The shared integrity gate, before the shadow replay in verifyBaseline
	// executes the directory's migrations and before any revision row is
	// written. Baseline's whole output is a claim about which migrations a
	// database already contains; deriving that claim from files that do not
	// match the checksum recorded beside them records the wrong history under
	// the right version numbers.
	migrationsFS, err := migrationsnapshot.CaptureExistingDirectory(opts.migrationsDir)
	if err != nil {
		return fmt.Errorf("capture migration directory: %w", err)
	}
	if _, err := migrationintegrity.GateWithPolicy(
		cmd.Context(), cmd.ErrOrStderr(), migrationsFS, dirFormat, integrityPolicy, migrationintegrity.Options{},
	); err != nil {
		return err
	}
	revisionFormat, err := migrateflags.ParseRevisionTableFormat(opts.revisionTableFormat)
	if err != nil {
		return err
	}
	runner, err := dbcli.ResolveRunner(cmd, opts.runner, projectconfig.Config{})
	if err != nil {
		return err
	}
	providerOpts := dbcli.ReplayOptions(runner,
		migrator.WithMigrationDirFormat(dirFormat),
		migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: opts.atlasEnv}),
	)
	// The resolver reads the directory alone, a file of any native migration
	// format included; it names a version as the revision table records it
	// and never connects. The rows are read again below, with the formats of
	// the engine the baseline is recorded on.
	provider, err := migrator.NewFSMigrationProvider(migrationsFS, append(slices.Clone(providerOpts), migrator.WithAnyMigrationFormat())...)
	if err != nil {
		return fmt.Errorf("error registering migrations: %w", err)
	}
	resolver := migrator.NewMigrator(nil, provider).WithRevisionTableFormat(revisionFormat)
	version, err := baselineVersion(opts.version, resolver, provider.Migrations())
	if err != nil {
		return err
	}
	// Count every covered migration. An Atlas baseline covers the same
	// prefix even though its revision table stores only the boundary.
	covered := baselineRows(version, provider.Migrations())

	connectTimeout, err := dbcli.ParseConnectTimeout(opts.connectTimeout)
	if err != nil {
		return err
	}
	lockTimeout, err := migrateflags.ParseMigrationLockTimeout(opts.lockTimeout)
	if err != nil {
		return err
	}
	connectCtx, cancelConnect := dbcli.ConnectContext(ctx, connectTimeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.dbURL)
	cancelConnect()
	if err != nil {
		return fmt.Errorf("error connecting to database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)

	// Before the migrator is built, so no revision row is written under a lock
	// the operator asked for and the target never took.
	if err := lockRequest.DecideSession(conn); err != nil {
		return err
	}

	provider, err = migrator.NewFSMigrationProvider(migrationsFS,
		append(providerOpts, migrator.WithMigrationFormats(migrator.MigrationFormatsOf(conn)...))...,
	)
	if err != nil {
		return fmt.Errorf("error registering migrations: %w", err)
	}
	conn.SchemaWriter().SetDryRun(opts.dryRun)
	mig := migrator.NewMigrator(conn, provider).
		WithMigrationsTable(opts.migrationsSchema, opts.migrationsTable).
		WithMigrationsEngine(opts.migrationsEngine).
		WithRevisionTableFormat(revisionFormat).
		WithMigrationLockTimeout(lockTimeout).
		WithMigrationLockName(lockName.Value)
	if opts.dryRun {
		// A dry run verifies nothing, and the shadow database is opened all
		// the same, so a --shadow-db nothing answers on fails the dry run
		// rather than the run it rehearses. A docker:// URL is parsed and no
		// container is started.
		names := urlname.Names{Target: urlname.Flag("--" + dbURLFlag), Dev: urlname.Flag("--" + shadowDBFlag)}
		if _, err := devreach.Server(ctx, conn.Info().Dialect, names, opts.shadowDB, connectTimeout); err != nil {
			return err
		}
		printDryRun(cmd.OutOrStdout(), opts, version, mig, lockName, revisionFormat, covered)
		return nil
	}

	// A `docker://` shadow database is provisioned here rather than handed to
	// the connector, which answered `unsupported database dialect: docker`
	// (stokaro/ptah#1701). It comes after the dry-run return above, so a run
	// that prints a plan and stops never starts a container; a directly
	// connectable URL passes through untouched.
	shadowDB, releaseShadow, err := dbcli.ResolveShadowDB(ctx, opts.shadowDB)
	if err != nil {
		return err
	}
	defer releaseShadow()

	runtime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return err
	}
	if err := verifyBaseline(ctx, baselineVerifyOptions{
		runtime:          runtime,
		diagnostics:      cmd.ErrOrStderr(),
		dbURL:            opts.dbURL,
		shadowDB:         shadowDB,
		rootDir:          opts.rootDir,
		version:          version,
		force:            opts.force,
		conn:             conn,
		connectTimeout:   connectTimeout,
		schemas:          schemas,
		migrationsDir:    opts.migrationsDir,
		migrationsFS:     migrationsFS,
		providerOpts:     providerOpts,
		trust:            dbcli.ShadowReplayTrust(cmd.Context()),
		migrationsEngine: opts.migrationsEngine,
		historyTables:    revisiontable.ConfiguredIn(string(revisionFormat), opts.migrationsSchema, opts.migrationsTable),
		revisionFormat:   revisionFormat,
		migrationsSchema: opts.migrationsSchema,
	}); err != nil {
		return err
	}
	if err := mig.BaselineWithOptions(ctx, migrator.BaselineOptions{Version: version, Force: opts.force}); err != nil {
		return err
	}

	fmt.Printf("Baselined %d migration(s) through version %s in %s\n",
		len(covered), resolver.VersionLabel(version), mig.MigrationsTableIdentifier())
	return nil
}

type baselineVerifyOptions struct {
	runtime schemaops.Runtime
	// diagnostics receives the warning for each declared object the entity
	// comparison could not check.
	diagnostics    io.Writer
	dbURL          string
	shadowDB       string
	rootDir        string
	version        int64
	force          bool
	conn           *dbschema.DatabaseConnection
	connectTimeout time.Duration
	schemas        []string
	migrationsDir  string
	migrationsFS   fs.FS
	providerOpts   []migrator.FSProviderOption
	// trust is the run's trust in the SQL the shadow replay runs.
	trust shadow.ReplayTrust
	// migrationsEngine is the storage engine of the revision table the shadow
	// replay writes, the one the target's revision table takes.
	migrationsEngine string
	// historyTables is [schemaops.CompareOptions.HistoryTables] of the entity
	// comparison.
	historyTables revisiontable.Tables
	// revisionFormat and migrationsSchema say where the target keeps them.
	revisionFormat   migrator.RevisionTableFormat
	migrationsSchema string
}

func verifyBaseline(ctx context.Context, opts baselineVerifyOptions) error {
	if err := schemaext.RequireRuntime(ctx, opts.runtime); err != nil {
		return err
	}
	handler := verificationErrorHandler{force: opts.force}
	if opts.shadowDB != "" {
		compareOpts := config.DefaultCompareOptions()
		if err := enumrebuild.RequestReorder(compareOpts); err != nil {
			return err
		}
		err := shadow.VerifyBaseline(ctx, shadow.BaselineVerifyOptions{
			MetadataTables:      opts.historyTables.Names,
			MetadataSchema:      opts.migrationsSchema,
			RevisionTableFormat: opts.revisionFormat,
			Runtime:             opts.runtime,
			ShadowDatabaseURL:   opts.shadowDB,
			TargetConnection:    opts.conn,
			MigrationsDir:       opts.migrationsDir,
			MigrationsFS:        opts.migrationsFS,
			Version:             opts.version,
			Dialect:             opts.conn.Info().Dialect,
			Capabilities:        opts.conn.Info().Capabilities,
			Schemas:             opts.schemas,
			ProviderOptions:     opts.providerOpts,
			ConnectTimeout:      opts.connectTimeout,
			Trust:               opts.trust,
			MigrationsEngine:    opts.migrationsEngine,
			CompareOptions:      compareOpts,
			Diagnostics:         opts.diagnostics,
			OnNotPlanned:        func(kept []string) { enumrebuild.ReportKept(opts.diagnostics, kept) },
		})
		handler.kind = "shadow"
		return handler.handle(err)
	}

	fmt.Printf("No --shadow-db provided; using weaker entity drift verification against the Go entities under --%s %q.\n",
		rootDirFlag, opts.rootDir)
	// Like the replay, this verification writes no SQL from what it reads.
	result, err := schemaops.Compare(readscope.Report(ctx), schemaops.CompareOptions{
		Runtime:        opts.runtime,
		Source:         schemaload.Options{RootDirs: []string{opts.rootDir}},
		DatabaseURL:    opts.dbURL,
		ConnectTimeout: opts.connectTimeout,
		Schemas:        opts.schemas,
		HistoryTables:  opts.historyTables,
	})
	if err != nil {
		return err
	}
	handler.kind = "drift"
	if !schemaload.DeclaresObjects(result.Generated) {
		return handler.handle(noEntitiesError(opts.rootDir))
	}
	undecidednote.Report(ctx, opts.diagnostics, result.Undecided, "the database", "the entities")
	unmodelednote.Report(ctx, opts.diagnostics, "the database", result.Database)
	enumrebuild.ReportKept(opts.diagnostics, enumrebuild.KeptOrders(result.Diff))
	return handler.handle(entityDriftError(result))
}

// noEntitiesError refuses an entity drift verification whose desired side
// declares nothing. Compared with nothing, every object of the target reads as
// removed, which says nothing about the target and looks like a schema defect.
// It is what a directory of SQL migrations meets when no --shadow-db is set,
// since --root-dir then reaches Go code without Ptah annotations, or none.
// --schemas chooses which schemas of the database are read and leaves the
// entities whole, so it plays no part here.
func noEntitiesError(rootDir string) error {
	return fmt.Errorf("baseline drift verification has nothing to compare against: the Go entities under --%s %q declare no object; "+
		"pass --%s to replay the migrations on a disposable database, or --%s to name the directory of Ptah-annotated Go entities",
		rootDirFlag, rootDir, shadowDBFlag, rootDirFlag)
}

// entityDriftError is the answer of the entity drift verification: nil when
// the database is shown to match the entities, and the reason otherwise.
//
// A declared object the read could not check is not shown to match. Recording
// a baseline says the database already holds what the migrations up to it
// create, so it is refused on one, as on a difference, and --force records it
// anyway.
func entityDriftError(result *schemaops.CompareResult) error {
	if result.Diff.HasChanges() {
		findings := safety.ClassifySchemaDiff(result.Diff)
		return fmt.Errorf("baseline drift verification failed: schema drift detected; findings: %v", findings)
	}
	if !result.Undecided.Empty() {
		return fmt.Errorf("baseline drift verification failed: %s; see the warnings above",
			undecidednote.Summary(result.Undecided))
	}
	return nil
}

type verificationErrorHandler struct {
	kind  string
	force bool
}

func (h verificationErrorHandler) handle(err error) error {
	if err == nil {
		return nil
	}
	if !h.force {
		return err
	}
	fmt.Printf("WARNING: %s verification failed but --force was set: %v\n", h.kind, err)
	return nil
}

// baselineVersion reads --version as the directory's file names spell it, so
// --version v1 names v1_x.sql and the order key it runs under is refused (see
// [migrator.Migrator.ResolveVersion]). Without the flag the baseline is the
// highest migration.
func baselineVersion(value string, resolver *migrator.Migrator, migrations []*migrator.Migration) (int64, error) {
	if value != "" {
		version, err := resolver.ResolveVersion(value)
		if err != nil {
			return 0, fmt.Errorf("invalid baseline version %q: %w", value, err)
		}
		if version <= 0 {
			return 0, fmt.Errorf("invalid baseline version %q", value)
		}
		if !slices.ContainsFunc(migrations, func(migration *migrator.Migration) bool { return migration.Version == version }) {
			return 0, fmt.Errorf("migration with version %q not found", value)
		}
		return version, nil
	}
	var version int64
	for _, migration := range migrations {
		if migration.Version > version {
			version = migration.Version
		}
	}
	if version == 0 {
		return 0, fmt.Errorf("migrations directory contains no migrations")
	}
	return version, nil
}

func baselineRows(version int64, migrations []*migrator.Migration) []*migrator.Migration {
	rows := make([]*migrator.Migration, 0, len(migrations))
	for _, migration := range migrations {
		if migration.Version <= version {
			rows = append(rows, migration)
		}
	}
	return rows
}

func printDryRun(
	out io.Writer,
	opts *options,
	version int64,
	mig *migrator.Migrator,
	lockName migratelock.Name,
	revisionFormat migrator.RevisionTableFormat,
	covered []*migrator.Migration,
) {
	fmt.Fprintln(out, "=== DRY RUN BASELINE ===")
	fmt.Fprintln(out, "No metadata rows will be written.")
	fmt.Fprintln(out, "Target schema not verified. With --shadow-db this preview only checks the connection.")
	fmt.Fprintf(out, "Database: %s\n", dburldisplay.Format(opts.dbURL))
	fmt.Fprintf(out, "Migrations directory: %s\n", opts.migrationsDir)
	fmt.Fprintf(out, "Metadata table: %s\n", mig.MigrationsTableIdentifier())
	if lockName.Explicit() {
		fmt.Fprintf(out, "Migration lock: %s\n", lockName.Value)
	}
	if revisionFormat == migrator.RevisionTableFormatAtlas {
		fmt.Fprintln(out, "One Atlas baseline row covers all the migrations listed below.")
	}
	// Show the version spelled by the file. In a directory keyed by
	// position, 00_x.sql can run under 1.
	fmt.Fprintf(out, "Baseline version: %s\n", mig.VersionLabel(version))
	fmt.Fprintln(out, "Rows:")
	for _, migration := range covered {
		fmt.Fprintf(out, "- version=%s description=%q\n", mig.VersionLabel(migration.Version), migration.Description)
	}
}
