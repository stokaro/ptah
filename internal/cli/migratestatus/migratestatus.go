// Package migratestatus implements "ptah migrations status", which reports
// applied and pending migrations for a live database and migrations
// directory.
package migratestatus

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/dbschema"
	"ptah.run/internal/cli/cliobs"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/dirtyhint"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/cli/internal/migratelock"
	"ptah.run/internal/cli/internal/migrationsource"
	"ptah.run/internal/cli/internal/reporttext"
	"ptah.run/internal/dblock"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/keyedversions"
	"ptah.run/internal/migrationintegrity"
	"ptah.run/internal/repaircommand"
	"ptah.run/internal/rundiag"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

const (
	dbURLFlag      = "db-url"
	migrationsFlag = "migrations-dir"
	dirFormatFlag  = "dir-format"
	atlasEnvFlag   = "atlas-env"
	verboseFlag    = "verbose"
	jsonFlag       = "json"
	exitCodeFlag   = "exit-code"
	plainHTTPFlag  = "plain-http"
	verifySumFlag  = "verify-sum"
)

type options struct {
	migrationLockName   string
	dbURL               string
	migrationsDir       string
	dirFormat           string
	atlasEnv            string
	verbose             bool
	jsonOutput          bool
	exitOnPending       bool
	plainHTTP           bool
	verifySum           bool
	connectTimeout      string
	configPath          string
	envName             string
	migrationsSchema    string
	migrationsTable     string
	migrationsEngine    string
	revisionTableFormat string
	logFormat           string
	logLevel            string
	metricsAddr         string
}

func NewMigrateStatusCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show current migration status",
		Long: `Show the current migration status of the database.

This command displays information about:
- Current database schema version
- Total number of available migrations
- Number of pending migrations
- List of pending migration versions

This is useful for checking the state of your database before running
migrations or for debugging migration issues.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			document := &statusDocument{enabled: opts.jsonOutput, out: cmd.OutOrStdout()}
			err := migrateStatusCommand(cmd, &opts, document)
			if err == nil {
				return nil
			}
			if writeErr := document.writeFailure(cmd.Context(), err); writeErr != nil {
				return errors.Join(err, writeErr)
			}
			return err
		},
	}
	registerFlags(cmd, &opts)
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

// Command is the command a status document names.
const Command = "migrations status"

// NewFailureDocument is what `migrations status --json` prints when it fails
// with err: the status contract version, the command and the error, and none
// of the status fields. A run that connected before it failed adds the
// server's dialect. A document carrying error is never a status.
func NewFailureDocument(err error) errorkind.Failure {
	return errorkind.NewFailure(migrator.StatusContractVersion, Command, err)
}

// statusDocument is the one document a --json run prints on standard output:
// the status when the run read one, and the failure otherwise. A failure that
// follows the status, such as the --exit-code verdict, adds no second one.
type statusDocument struct {
	enabled bool
	out     io.Writer
	written bool
	// dialect is the dialect the target server reported once the run
	// connected, and empty before. Both documents name it once it is known.
	dialect string
}

// writeStatus writes status as the run's document. Where mig runs its
// migrations under their positions, the numeric versions are left out and the
// version keys name each migration, since a position names none outside this
// run.
func (d *statusDocument) writeStatus(mig *migrator.Migrator, status *migrator.MigrationStatus) error {
	d.written = true
	document := *status
	document.Command = Command
	document.Dialect = d.dialect
	if mig.KeyedByPosition() {
		encoded, err := json.Marshal(&document)
		if err != nil {
			return fmt.Errorf("write the JSON result: %w", err)
		}
		return keyedversions.WriteIndented(d.out, encoded)
	}
	return outputJSON(d.out, &document)
}

// writeFailure writes the failure document for err, unless the run already
// wrote its document or was not asked for one. A run that connected before it
// failed names the server's dialect in it.
func (d *statusDocument) writeFailure(ctx context.Context, err error) error {
	if !d.enabled || d.written {
		return nil
	}
	d.written = true
	failure := NewFailureDocument(dburldisplay.RedactRecordedError(ctx, err))
	failure.Dialect = d.dialect
	encoder := json.NewEncoder(d.out)
	encoder.SetIndent("", "  ")
	if encodeErr := encoder.Encode(failure); encodeErr != nil {
		return fmt.Errorf("write the JSON result: %w", encodeErr)
	}
	return nil
}

func registerFlags(cmd *cobra.Command, opts *options) {
	flags := cmd.Flags()
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	flags.StringVar(&opts.migrationsDir, migrationsFlag, "", "Local directory, or an oci://, ecr://, s3://, gs:// or azureblob:// reference containing migration files (required)")
	flags.StringVar(&opts.dirFormat, dirFormatFlag, string(migrationfile.DirFormatAuto), "Migration directory format: auto, ptah, or atlas")
	flags.StringVar(&opts.atlasEnv, atlasEnvFlag, "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	flags.BoolVar(&opts.verbose, verboseFlag, false, "Enable verbose output with detailed migration information")
	flags.BoolVar(&opts.jsonOutput, jsonFlag, false,
		"Print the status as one JSON document, or the failure when the status cannot be read")
	flags.BoolVar(&opts.exitOnPending, exitCodeFlag, false,
		"Exit with 1 when the database is not up to date with the migration directory")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	flags.BoolVar(
		&opts.verifySum,
		verifySumFlag,
		false,
		migrationsource.VerifySumUsage(
			"Verify the migration directory against its ptah.sum or atlas.sum before reporting, "+
				"and fail when it carries neither. status reads the directory and executes none "+
				"of its SQL, so it runs no gate without this flag",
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
	migratelock.RegisterNameFlag(flags, &opts.migrationLockName)
	dbcli.RegisterMigrationsTableFlag(flags, &opts.migrationsTable)
	dbcli.RegisterMigrationsEngineFlag(flags, &opts.migrationsEngine)
	dbcli.RegisterRevisionTableFormatFlag(flags, &opts.revisionTableFormat)
}

//nolint:gocyclo // The status formats share one revision read and error handling.
func migrateStatusCommand(cmd *cobra.Command, opts *options, document *statusDocument) error {
	dbURL := opts.dbURL
	migrationsDir := opts.migrationsDir
	dirFormatValue := opts.dirFormat
	atlasEnv := opts.atlasEnv
	migrationsSchema := opts.migrationsSchema
	migrationsTable := opts.migrationsTable
	revisionFormatValue := opts.revisionTableFormat

	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return err
	}
	dbURL = dbcli.EffectiveString(
		cmd,
		dbURLFlag,
		dbURL,
		projectCfg.StringValue(projectconfig.StringDatabaseURL),
	)
	lockConfig := projectCfg.StringValue(projectconfig.StringMigrationMigrationLockName)
	lockRequest := migratelock.NameRequest(cmd, lockConfig.Present, dbURL)
	lockName, err := migratelock.ResolveName(lockRequest, dbcli.EffectiveString(cmd, migratelock.NameFlag, opts.migrationLockName, lockConfig))
	if err != nil {
		return err
	}
	migrationsDir, err = dbcli.EffectiveMigrationDir(cmd, migrationsFlag, migrationsDir, projectCfg)
	if err != nil {
		return err
	}
	dirFormatValue = dbcli.EffectiveString(
		cmd,
		dirFormatFlag,
		dirFormatValue,
		projectCfg.StringValue(projectconfig.StringMigrationFormat),
	)
	atlasEnv = dbcli.EffectiveString(
		cmd,
		atlasEnvFlag,
		atlasEnv,
		projectCfg.StringValue(projectconfig.StringEnvName),
	)
	migrationsSchema = dbcli.EffectiveString(
		cmd,
		dbcli.MigrationsSchemaFlagName,
		migrationsSchema,
		projectCfg.StringValue(projectconfig.StringMigrationRevisionsSchema),
	)
	migrationsTable = dbcli.EffectiveString(
		cmd,
		dbcli.MigrationsTableFlagName,
		migrationsTable,
		projectCfg.StringValue(projectconfig.StringMigrationRevisionsTable),
	)
	revisionFormatValue = dbcli.EffectiveString(
		cmd,
		dbcli.RevisionTableFormatFlagName,
		revisionFormatValue,
		projectCfg.StringValue(projectconfig.StringMigrationRevisionFormat),
	)
	connectTimeoutValue := dbcli.EffectiveString(
		cmd,
		dbcli.ConnectTimeoutFlagName,
		opts.connectTimeout,
		projectCfg.StringValue(projectconfig.StringMigrationConnectTimeout),
	)

	runtime, err := cliobs.Start(context.WithoutCancel(cmd.Context()), cliobs.Options{
		Command:     "migrations.status",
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
	emit := cliobs.NewEmitter(cmd.OutOrStdout(), runtime)

	if dbURL == "" {
		return dbcli.MissingProjectValue(projectCfg, fmt.Errorf("database URL is required"))
	}

	if migrationsDir == "" {
		return dbcli.MissingProjectValue(projectCfg, fmt.Errorf("migrations directory is required"))
	}

	dirFormat, err := migrationfile.ParseDirFormat(dirFormatValue)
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
	dirFormat = source.DirFormat

	// The gate runs ONLY when the operator asked for it.
	//
	// status is deliberately outside the always-on integrity class that
	// stokaro/ptah#1450 gave every verb which EXECUTES SQL from the directory.
	// status executes none of it, and it is the verb an operator reaches for
	// while diagnosing a directory that has drifted — a default gate here would
	// refuse to describe the very thing being investigated, and would turn a
	// long-standing exit 0 into an exit 2 for every project whose directory has
	// drifted for a reason they already know about.
	//
	// --verify-sum is the opt-in that makes the report itself an integrity
	// claim, which is what stokaro/ptah#928 item 4 asked for. A CI job reading
	// status to decide whether to deploy wants the directory checked, and wants
	// a directory carrying no sum at all to fail rather than report cleanly.
	// The provenance qualifier rides along, so status cannot claim more for a
	// movable OCI tag than `up` does.
	//
	// The warning goes to standard error under --json, because a `Warning:`
	// line on standard output would corrupt the document a caller is parsing.
	//
	// The escape-hatch policy is resolved here rather than at the top of the
	// command for the same reason the gate itself is conditional: status is
	// outside the always-on integrity class, so a run that was never going to
	// check anything has no configuration to refuse. It still resolves BEFORE
	// the one gate it does run, so a malformed value refuses `--verify-sum`
	// whatever state the directory is in — and status runs a single gate, so
	// there is no second one that could observe a different value.
	if opts.verifySum {
		integrityPolicy, err := migrationintegrity.Resolve()
		if err != nil {
			return err
		}
		if err := migrationsource.Verify(
			cmd.Context(), cmd.ErrOrStderr(), integrityEmitter(cmd, runtime, opts), runtime, source, dirFormat, integrityPolicy,
			migrationsource.VerifyOptions{RequireSum: true, Verbose: opts.verbose},
		); err != nil {
			return err
		}
	} else {
		// The gate reports the files atlas.sum leaves out of the run when it
		// runs. Without it, status still counts the directory as a run would
		// read it, so it names what that count leaves out, as `migrate
		// status` does on the compatibility surface.
		migrationintegrity.ReportUncoveredIn(cmd.Context(), cmd.ErrOrStderr(), source.FileSystem, dirFormat)
	}

	revisionFormat, err := migrateflags.ParseRevisionTableFormat(revisionFormatValue)
	if err != nil {
		return err
	}

	connectTimeout, err := dbcli.ParseConnectTimeout(connectTimeoutValue)
	if err != nil {
		return err
	}

	connectCtx, cancelConnect := dbcli.ConnectContext(cmd.Context(), connectTimeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, dbURL)
	cancelConnect()
	if err != nil {
		return fmt.Errorf("error connecting to database: %w", errorkind.TargetConnection(err))
	}
	defer dbschema.CloseAndWarn(conn)
	document.dialect = conn.Info().Dialect
	if err := lockRequest.DecideSession(conn); err != nil {
		return err
	}
	// A status is a read, and an account that may only read the database has
	// to be able to ask for one. With the writer in dry-run mode the migrator
	// inspects the migrations table instead of creating it, and an absent
	// table reads as no migrations applied, as `ptah-compat migrate status`
	// reads it. Without it, the status of an empty database leaves a
	// schema_migrations table behind, and a SELECT-only account is refused
	// with the server's CREATE denial (stokaro/ptah#3893).
	restore := dbcli.SuppressSchemaWrites(conn)
	defer restore()

	newReader := func(conn *dbschema.DatabaseConnection) (*migrator.Migrator, error) {
		mig, err := migrator.NewFSMigrator(
			conn,
			migrationsFS,
			migrator.WithMigrationDirFormat(dirFormat),
			migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: atlasEnv}),
			migrator.WithRepeatableMigrations(),
		)
		if err != nil {
			return nil, fmt.Errorf("error registering migrations: %w", err)
		}
		return mig.WithMigrationsTable(migrationsSchema, migrationsTable).
			WithMigrationsEngine(opts.migrationsEngine).
			WithMigrationLockName(lockName.Value).
			WithRevisionTableFormat(revisionFormat).
			WithLogger(slog.New(rundiag.WarnFloor(runtime.Logger().Handler()))).
			WithObserver(runtime.Observer()), nil
	}
	mig, err := newReader(conn)
	if err != nil {
		return err
	}

	// Get migration status
	status, err := mig.GetMigrationStatus(cmd.Context())
	if err != nil {
		return fmt.Errorf("error getting migration status: %w", err)
	}
	if revision := status.DirtyRevision; revision != nil && revision.MayBeRunning() {
		status = pendingActivity(cmd.Context(), conn, mig.MigrationLockName(), status, newReader)
	}
	// A dirty row quotes the statement it stopped at and the server's answer.
	status = reporttext.Status(cmd.Context(), status)

	if opts.jsonOutput {
		if err := document.writeStatus(mig, status); err != nil {
			return err
		}
	} else if err := outputHuman(emit, status, conn, humanStatusSource{
		dbURL:    dbURL,
		migrator: mig,
		// The flags a recovery command needs to read what this command read:
		// the inputs the migrator above was built from.
		reading: dirtyhint.Reading{
			Dir:            migrationsFS,
			DirFormat:      dirFormat,
			RevisionFormat: revisionFormat,
			Schema:         migrationsSchema,
			Table:          migrationsTable,
		},
	}, opts.verbose); err != nil {
		return err
	}

	if opts.exitOnPending {
		return notUpToDateExitCode(status)
	}
	return nil
}

// integrityEmitter selects where the integrity gate's operator-facing output
// goes.
//
// Everything else this verb prints for a human is suppressed under --json by
// the output branch at the end of the run, but the gate speaks BEFORE that
// branch is reached and cannot be routed the same way. Writing its provenance
// warning to standard output under --json would put a `Warning:` line in front
// of the document a caller is parsing, which is a worse failure than the
// warning is a help: the caller sees a JSON parse error rather than the
// unpinned tag the warning is about.
func integrityEmitter(cmd *cobra.Command, runtime *cliobs.Runtime, opts *options) cliobs.Emitter {
	if opts.jsonOutput {
		return cliobs.NewEmitter(cmd.ErrOrStderr(), runtime)
	}
	return cliobs.NewEmitter(cmd.OutOrStdout(), runtime)
}

func shutdownObservability(runtime *cliobs.Runtime) {
	ctx, cancel := context.WithTimeout(context.Background(), cliobs.ShutdownTimeout)
	defer cancel()
	if err := runtime.Shutdown(ctx); err != nil {
		runtime.Logger().Warn("failed to shut down observability", "error", err)
	}
}

// notUpToDateExitCode answers the --exit-code question: is this database up to
// date with the directory in front of it.
//
// A modified migration is the second reason it is not, and it is reported
// first because nothing may apply anything while one exists. It is not a
// pending change, so HasPendingChanges alone would hand a deployment gate a
// zero over an edited history (stokaro/ptah#3438).
func notUpToDateExitCode(status *migrator.MigrationStatus) error {
	if len(status.MissingMigrations) > 0 {
		return exitcode.New(1, errors.New("applied migrations with no file detected"))
	}
	if len(modifiedMigrations(status)) > 0 {
		return exitcode.New(1, errors.New("modified migrations detected"))
	}
	if status.HasPendingChanges {
		return exitcode.New(1, errors.New("pending migrations available"))
	}
	return nil
}

// modifiedMigrations returns the records whose file no longer accounts for the
// checksum the database recorded, in directory order.
//
// The verdict is the migrator's, computed once per status read by the same
// classifier the apply paths verify through; this only selects the records
// carrying it.
func modifiedMigrations(status *migrator.MigrationStatus) []migrator.MigrationRecord {
	var modified []migrator.MigrationRecord
	for _, record := range status.Migrations {
		if record.State == migrator.MigrationStateModified {
			modified = append(modified, record)
		}
	}
	return modified
}

func outputJSON(w io.Writer, status *migrator.MigrationStatus) error {
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(status)
}

// humanStatusSource is the address a status was read from, the migrator it was
// read with, and how that was built, which the commands the status names repeat
// to read the same directory and revision table.
type humanStatusSource struct {
	dbURL    string
	migrator *migrator.Migrator
	reading  dirtyhint.Reading
}

//nolint:gocognit,gocyclo // Each status section has a separate presence condition and fixed display order.
func outputHuman(emit cliobs.Emitter, status *migrator.MigrationStatus, conn *dbschema.DatabaseConnection, source humanStatusSource, verbose bool) error { //revive:disable-line:flag-parameter output mode is caller-owned command state
	mig := source.migrator
	emit.Println("=== MIGRATION STATUS ===")
	emit.Printf("Database: %s\n", dburldisplay.Format(source.dbURL))
	emit.Printf("Dialect: %s\n", conn.Info().Dialect)
	// The schema the history is read from, which on SQL Server is dbo or the
	// URL's schema parameter whatever schema the account works in.
	emit.Printf("Schema: %s\n", cmp.Or(mig.MigrationsSchema(), conn.Info().Schema))
	emit.Println()

	emit.Printf("Current Version: %s\n", mig.VersionLabel(status.CurrentVersion))
	emit.Printf("Total Migrations: %d\n", status.TotalMigrations)
	emit.Printf("Applied Migrations: %d\n", len(status.AppliedMigrations))
	emit.Printf("Pending Migrations: %d\n", len(status.PendingMigrations))
	emit.Printf("Out-of-order Migrations: %d\n", len(status.OutOfOrderMigrations))
	writeRepeatables(emit, status.Repeatables)
	if running := status.RunningRevision; running != nil {
		emit.Printf("Status: Migration %s is running (%s, %d/%d statements applied). The migration lock is held.\n", mig.VersionLabel(running.Version), running.Direction, running.Applied, running.Total)
		return nil
	}
	if pending := status.UnconfirmedRevision; pending != nil {
		emit.Printf("Status: Migration %s is running or was interrupted. The migration lock could not be checked.\n", mig.VersionLabel(pending.Version))
		return nil
	}

	if status.DirtyRevision != nil {
		emit.Println("Status: ❌ Dirty migration state detected")
		emit.Printf(
			"Dirty Migration: version=%s state=%s direction=%s applied=%d/%d\n",
			mig.VersionLabel(status.DirtyRevision.Version),
			status.DirtyRevision.State,
			status.DirtyRevision.Direction,
			status.DirtyRevision.Applied,
			status.DirtyRevision.Total,
		)
		if status.DirtyRevision.Error != "" {
			emit.Printf("Error: %s\n", status.DirtyRevision.Error)
		}
		if status.DirtyRevision.ErrorStatement != "" {
			emit.Printf("Error Statement: %s\n", status.DirtyRevision.ErrorStatement)
		}
		emit.Printf("\n%s\n", dirtyhint.Recovery(dirtyhint.Revision{
			Revision:        status.DirtyRevision,
			OwnTransactions: mig.RevisionBodyOpensOwnTransactions(*status.DirtyRevision),
			FileStatements:  dirtyhint.FileStatements(mig, *status.DirtyRevision),
			CommittedPart:   mig.RevisionMayHaveCommittedPart(*status.DirtyRevision),
			NativeFormat:    mig.RevisionBodyFormat(*status.DirtyRevision),
			Selection:       source.reading.Selection(),
		}))
		return nil
	}

	if dirty := dirtyRepeatables(status.Repeatables); len(dirty) > 0 {
		emit.Println("Status: ❌ Repeatable migration did not finish")
		for _, record := range dirty {
			emit.Printf("Dirty Repeatable: identity=%s state=%s attempted=%s no_transaction=%t orphaned=%t\n",
				record.Identity, record.State, record.AttemptChecksum, record.NoTransaction, record.Orphaned)
			if record.Error != "" {
				emit.Printf("Error: %s\n", record.Error)
			}
		}
		emit.Printf("\n%s\n", dirtyRepeatableHint(dirty, source.reading.Selection()))
		return nil
	}

	if len(status.MissingMigrations) > 0 {
		emit.Println("Status: ❌ Applied migration with no file")
		for _, record := range status.MissingMigrations {
			emit.Printf(
				"Missing Migration: version=%s description=%s recorded=%s\n",
				mig.VersionLabel(record.Version), record.Description, record.AppliedChecksum,
			)
		}
		emit.Println("\nThe database recorded these as applied and this directory has no file " +
			"for them, so nothing here can say what they did or roll them back. Either the files " +
			"were removed and belong back, or this is an older release in front of a database a " +
			"newer one migrated.")
		return nil
	}

	if modified := modifiedMigrations(status); len(modified) > 0 {
		emit.Println("Status: ❌ Modified migration detected")
		for _, record := range modified {
			emit.Printf(
				"Modified Migration: version=%s description=%s recorded=%s current=%s\n",
				mig.VersionLabel(record.Version), record.Description, record.AppliedChecksum, record.Checksum,
			)
		}
		emit.Println("\nThe file changed after the database applied it. Applying refuses until " +
			"the file carries the bytes that ran, so put those back first; the change you " +
			"wanted belongs in a new migration after that.")
		return nil
	}

	if status.HasPendingChanges {
		emit.Println("Status: ⚠️  Pending migrations available")

		if verbose && len(status.PendingMigrations) > 0 {
			emit.Println("\nPending migration versions:")
			for _, version := range status.PendingMigrations {
				emit.Printf("  - %s\n", mig.VersionLabel(version))
			}
		}
		if verbose && len(status.OutOfOrderMigrations) > 0 {
			emit.Println("\nOut-of-order migration versions:")
			for _, version := range status.OutOfOrderMigrations {
				emit.Printf("  - %s\n", mig.VersionLabel(version))
			}
		}

		emit.Println("\nRun 'ptah migrations up' to apply pending migrations and run new or changed repeatable migrations.")
	} else {
		emit.Println("Status: ✅ Database is up to date")
	}

	if verbose {
		emit.Println("\n=== DETAILED INFORMATION ===")

		if status.TotalMigrations == 0 {
			emit.Println("No migrations found in the migrations directory.")
		} else {
			emit.Printf("Applied migrations: %d\n", len(status.AppliedMigrations))

			if len(status.PendingMigrations) > 0 {
				emit.Printf("Next migration to apply: %s\n", mig.VersionLabel(status.PendingMigrations[0]))
			}
		}
	}

	return nil
}

// dirtyRepeatableHint says how to recover the dirty records. A record whose
// file is still in the directory runs again under --allow-dirty; one no file
// carries cannot, so its row is removed instead, and when every dirty record
// is of that kind, retrying is not the first step to offer. Both commands
// carry selection, so they read the directory and the record this status read.
func dirtyRepeatableHint(dirty []migrator.RepeatableRecord, selection repaircommand.Selection) string {
	const refuses = "An up run refuses while a repeatable migration's last attempt has no successful outcome."
	orphaned := "A record whose file is no longer in the directory cannot run again, so --allow-dirty does not " +
		"clear it: check what it left behind, then remove its row with " +
		repaircommand.RepeatableRepairTemplate(selection) + "."
	withFile := slices.ContainsFunc(dirty, func(record migrator.RepeatableRecord) bool { return !record.Orphaned })
	withoutFile := slices.ContainsFunc(dirty, func(record migrator.RepeatableRecord) bool { return record.Orphaned })
	if !withFile {
		return refuses + " " + orphaned
	}
	hint := refuses + " Fix the cause, then run 'ptah migrations up --allow-dirty" + string(selection) + "', which runs " +
		"it again from its first statement. When it ran without a transaction, check what it left behind first."
	if withoutFile {
		hint += " " + orphaned
	}
	return hint
}

// writeRepeatables prints the directory's repeatable migrations, one line
// each, in the order an up run executes them, and then, counted apart, the
// records no file of the directory carries, with the digest that last applied.
// A directory and a database without repeatable migrations print nothing.
func writeRepeatables(emit cliobs.Emitter, records []migrator.RepeatableRecord) {
	var files, orphaned []migrator.RepeatableRecord
	for _, record := range records {
		if record.Orphaned {
			orphaned = append(orphaned, record)
			continue
		}
		files = append(files, record)
	}
	if len(files) > 0 {
		emit.Printf("Repeatable Migrations: %d\n", len(files))
	}
	for _, record := range files {
		emit.Printf("  %s %s %s\n", record.Identity, record.State, record.Checksum)
	}
	if len(orphaned) > 0 {
		emit.Printf("Repeatable migration records with no file in the directory: %d\n", len(orphaned))
	}
	for _, record := range orphaned {
		emit.Println(orphanLine(record))
	}
}

// orphanLine is one record no file carries: its identity, its state, and the
// digest that last applied, when one did.
func orphanLine(record migrator.RepeatableRecord) string {
	line := "  " + record.Identity + " " + record.State
	if record.AppliedChecksum != "" {
		line += " " + record.AppliedChecksum
	}
	return line
}

// dirtyRepeatables returns the records whose last attempt failed or recorded
// no outcome.
func dirtyRepeatables(records []migrator.RepeatableRecord) []migrator.RepeatableRecord {
	var dirty []migrator.RepeatableRecord
	for _, record := range records {
		if record.State == migrator.RepeatableStateFailed || record.State == migrator.RepeatableStateRunning {
			dirty = append(dirty, record)
		}
	}
	return dirty
}

// A pending checkpoint is written before execution. Only a nonblocking
// probe of the same lock can distinguish an active runner from a stale row.
func pendingActivity(ctx context.Context, conn *dbschema.DatabaseConnection, name string,
	status *migrator.MigrationStatus, newReader func(*dbschema.DatabaseConnection) (*migrator.Migrator, error),
) *migrator.MigrationStatus {
	var fresh *migrator.MigrationStatus
	state := migrator.MigrationStateUnconfirmed
	if dblock.Supported(conn.Info().Dialect) || !conn.Info().Provider.IsZero() {
		acquired := false
		probeErr, releaseErr := dblock.WithPreviewLockSession(ctx, conn, name, dblock.NoWait, func(session *dbschema.DatabaseConnection, lock *dblock.Lock) error {
			acquired = true
			if !lock.Supported() {
				return nil
			}
			// A runner can finish between the first read and acquisition.
			// Only the snapshot read under the lock can justify repair.
			restore := dbcli.SuppressSchemaWrites(session)
			defer restore()
			reader, err := newReader(session)
			if err != nil {
				return err
			}
			fresh, err = reader.GetMigrationStatus(ctx)
			return err
		})
		if probeErr == nil && releaseErr == nil && fresh != nil {
			return fresh
		}
		if !acquired && dblock.IsTimeout(probeErr) {
			state = migrator.MigrationStateRunning
		}
	}
	markActivity(status, state)
	return status
}

func markActivity(status *migrator.MigrationStatus, state string) {
	revision := *status.DirtyRevision
	revision.Dirty = false
	revision.Error = ""
	revision.ErrorStatement = ""
	revision.State = state
	status.DirtyRevision = nil
	status.HasPendingChanges = true
	if state == migrator.MigrationStateRunning {
		status.RunningRevision = &revision
	} else {
		status.UnconfirmedRevision = &revision
	}
	for i, record := range status.Migrations {
		if record.Version == revision.Version && record.State == migrator.MigrationStateDirty {
			status.Migrations[i].State = state
		}
	}
}
