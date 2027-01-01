// Package migratemaint holds the flag surface and applied-migration guard shared
// by the migration-directory maintenance commands (`ptah migrations rm | edit |
// rebase`, #662). Each command mutates the on-disk migration set through
// internal/migrateops and refuses to rewrite already-applied history.
package migratemaint

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/config/projectconfig"
	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/migrateops"
	"ptah.run/internal/rundiag"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// Options are the flags common to every maintenance command.
type Options struct {
	DBURL         string
	MigrationsDir string
	// Versions are the migrations the command operates on, in the order given.
	Versions   []string
	DirFormat  string
	Force      bool
	AtlasEnv   string
	ConfigPath string
	EnvName    string

	ConnectTimeout      string
	MigrationsSchema    string
	MigrationsTable     string
	MigrationsEngine    string
	RevisionTableFormat string
}

// RegisterFlags installs the shared maintenance flags on a command that operates
// on one migration.
func RegisterFlags(flags *pflag.FlagSet, opts *Options) {
	opts.Versions = make([]string, 1)
	flags.StringVar(&opts.Versions[0], "version", "", "Migration version to operate on (required)")
	registerSharedFlags(flags, opts)
}

// RegisterRepeatableFlags installs the shared maintenance flags on a command
// that operates on several migrations in one run.
func RegisterRepeatableFlags(flags *pflag.FlagSet, opts *Options) {
	flags.StringArrayVar(&opts.Versions, "version", nil,
		"Migration version to operate on; repeat the flag for more than one, in the order to act on them (required)")
	registerSharedFlags(flags, opts)
}

func registerSharedFlags(flags *pflag.FlagSet, opts *Options) {
	flags.StringVar(&opts.MigrationsDir, "migrations-dir", "./migrations", "Directory containing migration files")
	flags.StringVar(&opts.DirFormat, "dir-format", string(migrationfile.DirFormatAuto), "Migration directory format: auto, ptah, or atlas")
	flags.StringVar(&opts.DBURL, "db-url", "", "Database URL used to verify applied state (default: project database URL)")
	flags.BoolVar(&opts.Force, "force", false, "Proceed even when the migration is already applied")
	flags.StringVar(&opts.AtlasEnv, "atlas-env", "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.ConnectTimeout)
	dbcli.RegisterConfigFlag(flags, &opts.ConfigPath)
	dbcli.RegisterEnvFlag(flags, &opts.EnvName)
	dbcli.RegisterMigrationsSchemaFlag(flags, &opts.MigrationsSchema)
	dbcli.RegisterMigrationsTableFlag(flags, &opts.MigrationsTable)
	dbcli.RegisterMigrationsEngineFlag(flags, &opts.MigrationsEngine)
	dbcli.RegisterRevisionTableFormatFlag(flags, &opts.RevisionTableFormat)
}

// Resolved holds the validated directory, versions, and format for an operation.
// It names at least one version, and exactly one for a command registered with
// [RegisterFlags].
type Resolved struct {
	Dir      string
	Versions []string
	Format   migrationfile.DirFormat
}

// Resolve validates the directory, requires a version, and parses the directory
// format.
func (o *Options) Resolve(cmd *cobra.Command) (Resolved, error) {
	cfg, err := dbcli.LoadProjectConfig(cmd, o.ConfigPath)
	if err != nil {
		return Resolved{}, err
	}
	if err := o.applyProjectConfig(cmd, cfg); err != nil {
		return Resolved{}, err
	}
	if o.MigrationsDir == "" {
		return Resolved{}, fmt.Errorf("--migrations-dir is required")
	}
	if err := cmdutil.StatDir(o.MigrationsDir); err != nil {
		return Resolved{}, err
	}
	if len(o.Versions) == 0 || slices.Contains(o.Versions, "") {
		return Resolved{}, fmt.Errorf("--version is required")
	}
	format, err := migrationfile.ParseDirFormat(o.DirFormat)
	if err != nil {
		return Resolved{}, err
	}
	return Resolved{Dir: o.MigrationsDir, Versions: o.Versions, Format: format}, nil
}

func (o *Options) applyProjectConfig(cmd *cobra.Command, cfg projectconfig.Config) error {
	dir, err := dbcli.EffectiveMigrationDir(cmd, "migrations-dir", o.MigrationsDir, cfg)
	if err != nil {
		return err
	}
	o.MigrationsDir = dir
	effective := func(flag, value string, field projectconfig.StringField) string {
		return dbcli.EffectiveString(cmd, flag, value, cfg.StringValue(field))
	}
	o.DBURL = effective("db-url", o.DBURL, projectconfig.StringDatabaseURL)
	o.DirFormat = effective("dir-format", o.DirFormat, projectconfig.StringMigrationFormat)
	o.AtlasEnv = effective("atlas-env", o.AtlasEnv, projectconfig.StringEnvName)
	o.ConnectTimeout = effective(dbcli.ConnectTimeoutFlagName, o.ConnectTimeout, projectconfig.StringMigrationConnectTimeout)
	o.MigrationsSchema = effective(dbcli.MigrationsSchemaFlagName, o.MigrationsSchema, projectconfig.StringMigrationRevisionsSchema)
	o.MigrationsTable = effective(dbcli.MigrationsTableFlagName, o.MigrationsTable, projectconfig.StringMigrationRevisionsTable)
	o.RevisionTableFormat = effective(dbcli.RevisionTableFormatFlagName, o.RevisionTableFormat, projectconfig.StringMigrationRevisionFormat)
	return nil
}

// Change specifies whether a failed migration will keep its version.
type Change uint8

const (
	// RemoveOrRename leaves the dirty revision without a file for repair.
	RemoveOrRename Change = iota
	// Edit keeps the file available for repair.
	Edit
)

// Guard preserves applied history of each of versions. A dirty migration still
// needs its files for repair, but editing the SQL can be part of that repair.
func (o *Options) Guard(ctx context.Context, w io.Writer, versions []string, format migrationfile.DirFormat, change Change) error {
	if o.DBURL == "" {
		fmt.Fprintln(w, "warning: --db-url not provided; applied migration state was not verified")
		return nil
	}
	if o.Force {
		return nil
	}

	revisionFormat, err := migrateflags.ParseRevisionTableFormat(o.RevisionTableFormat)
	if err != nil {
		return err
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(o.ConnectTimeout)
	if err != nil {
		return err
	}

	connectCtx, cancelConnect := dbcli.ConnectContext(ctx, connectTimeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, o.DBURL)
	cancelConnect()
	if err != nil {
		return fmt.Errorf("error connecting to database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)
	// The guard reads the applied history and writes nothing. With the writer
	// in dry-run mode the migrator inspects the revision table instead of
	// creating it, and an absent table reads as nothing applied. Without it, a
	// guard over a database with no history leaves an empty revision table
	// behind, and refuses an account that cannot create one. A SELECT-only
	// account gets through the guard over a database with no history only.
	restore := dbcli.SuppressSchemaWrites(conn)
	defer restore()

	mig, err := migrator.NewFSMigrator(
		conn,
		os.DirFS(o.MigrationsDir),
		migrator.WithMigrationDirFormat(format),
		migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: o.AtlasEnv}),
	)
	if err != nil {
		return fmt.Errorf("error preparing migrator: %w", err)
	}
	mig = mig.WithMigrationsTable(o.MigrationsSchema, o.MigrationsTable).
		WithMigrationsEngine(o.MigrationsEngine).
		WithRevisionTableFormat(revisionFormat).
		WithLogger(slog.New(rundiag.WarnFloor(slog.Default().Handler())))

	revisions, err := mig.GetRevisions(ctx)
	if err != nil {
		return fmt.Errorf("error reading applied migrations: %w", err)
	}
	reading := migrationfile.Reading{Format: format, MigrationFormats: migrator.MigrationFormatsOf(conn)}
	files, err := reading.Discover(os.DirFS(o.MigrationsDir))
	if err != nil {
		return fmt.Errorf("error reading migrations: %w", err)
	}
	for _, version := range versions {
		if err := checkHistory(files, revisions, version, change); err != nil {
			return err
		}
	}
	return nil
}

func checkHistory(files []migrationfile.File, revisions []migrator.MigrationRevision, version string, change Change) error {
	version, err := migrateops.ResolveVersion(files, version)
	if err != nil {
		return err
	}
	var orderKey int64
	for _, file := range files {
		if !file.Repeatable && file.RevisionVersion() == version {
			orderKey = file.OrderKey
			break
		}
	}
	applied := make([]string, 0, len(revisions))
	for _, rev := range revisions {
		// Ptah rows store an order key. Atlas rows store the spelling itself.
		if rev.RevisionVersion() != version && (rev.AtlasVersion != "" || orderKey == 0 || rev.Version != orderKey) {
			continue
		}
		if rev.Dirty || rev.State != "applied" {
			if change != Edit {
				return fmt.Errorf("migration version %s is dirty (state=%s applied=%d/%d), inspect the database and run ptah migrations repair --version %s before changing history", version, rev.State, rev.Applied, rev.Total, version)
			}
			continue
		}
		applied = append(applied, version)
	}
	return migrateops.EnsureNotApplied(applied, version)
}
