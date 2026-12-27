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
	"strconv"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/config/projectconfig"
	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/migrateops"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// Options are the flags common to every maintenance command.
type Options struct {
	DBURL         string
	MigrationsDir string
	Version       string
	DirFormat     string
	Force         bool
	AtlasEnv      string
	ConfigPath    string
	EnvName       string

	ConnectTimeout      string
	MigrationsSchema    string
	MigrationsTable     string
	MigrationsEngine    string
	RevisionTableFormat string
}

// RegisterFlags installs the shared maintenance flags on a command.
func RegisterFlags(flags *pflag.FlagSet, opts *Options) {
	flags.StringVar(&opts.MigrationsDir, "migrations-dir", "./migrations", "Directory containing migration files")
	flags.StringVar(&opts.Version, "version", "", "Migration version to operate on (required)")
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

// Resolved holds the validated directory, version, and format for an operation.
type Resolved struct {
	Dir     string
	Version int64
	Format  migrationfile.DirFormat
}

// Resolve validates the directory, parses the version, and parses the directory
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
	if o.Version == "" {
		return Resolved{}, fmt.Errorf("--version is required")
	}
	version, err := strconv.ParseInt(o.Version, 10, 64)
	if err != nil || version <= 0 {
		return Resolved{}, fmt.Errorf("invalid --version %q: must be a positive integer", o.Version)
	}
	format, err := migrationfile.ParseDirFormat(o.DirFormat)
	if err != nil {
		return Resolved{}, err
	}
	return Resolved{Dir: o.MigrationsDir, Version: version, Format: format}, nil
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

// Guard refuses to modify an already-applied version. With --db-url it queries
// the applied set and enforces migrateops.EnsureNotApplied; without --db-url it
// warns to w that applied state could not be verified and proceeds (mirroring how
// hash treats the database as optional).
func (o *Options) Guard(ctx context.Context, w io.Writer, version int64, format migrationfile.DirFormat) error {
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
		WithLogger(slog.New(dbcli.WarnFloor(slog.Default().Handler())))

	applied, err := mig.GetAppliedMigrations(ctx)
	if err != nil {
		return fmt.Errorf("error reading applied migrations: %w", err)
	}
	reading := migrationfile.Reading{Format: format, MigrationFormats: migrator.MigrationFormatsOf(conn)}
	appliedVersions, err := appliedFileVersions(o.MigrationsDir, reading, applied)
	if err != nil {
		return err
	}
	return migrateops.EnsureNotApplied(appliedVersions, version)
}

// appliedFileVersions returns the versions the files spell of the applied
// order keys. The migrator reports order keys, which are positions in an Atlas
// directory whose files run under their positions, and --version names the
// number a file spells: 2 names 2_x.sql, which runs under 3 after 00_x.sql and
// 1_x.sql, never the file that runs under 2. The directory is read as the
// migrator read it, with the migration formats of the guarded engine.
func appliedFileVersions(dir string, reading migrationfile.Reading, applied []int64) ([]int64, error) {
	files, err := reading.Discover(os.DirFS(dir))
	if err != nil {
		return nil, fmt.Errorf("error reading migrations: %w", err)
	}
	versions := make([]int64, 0, len(applied))
	for _, file := range files {
		if !file.Repeatable && slices.Contains(applied, file.OrderKey) {
			versions = append(versions, file.Version)
		}
	}
	return versions, nil
}
