// Package revisiontarget holds the settings that say which database a migration
// command works on, which migration directory it reads and where the history is
// kept. Every command that reads or changes a history registers them here,
// merges the project under them once and connects through [Connect], so a new
// setting or check reaches all of them.
package revisiontarget

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"ptah.run/config/projectconfig"
	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/cli/internal/migratelock"
	"ptah.run/internal/cli/internal/migratetimeout"
	"ptah.run/internal/errorkind"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

// The flags of the settings that have no name in package dbcli.
const (
	DatabaseURLFlag      = "db-url"
	MigrationsDirFlag    = "migrations-dir"
	DirFormatFlag        = "dir-format"
	AtlasEnvFlag         = "atlas-env"
	LockTimeoutFlag      = "lock-timeout"
	StatementTimeoutFlag = "statement-timeout"
)

// PublishedDirUsage is the help of a directory flag that also takes a reference
// to a published directory.
const PublishedDirUsage = "Local directory, or an oci://, ecr://, s3://, gs:// or azureblob:// reference containing migration files (required)"

// Options are the settings as the flags hold them, and after
// [Options.ApplyProject] with the project's values where no flag gave one.
type Options struct {
	DatabaseURL string
	// MigrationsDir, DirFormat and AtlasEnv say how a command reads the
	// directory. A command without one leaves them empty.
	MigrationsDir string
	DirFormat     string
	AtlasEnv      string
	// MigrationsSchema, MigrationsTable and RevisionTableFormat name the
	// revision table, and MigrationsEngine its storage engine.
	MigrationsSchema    string
	MigrationsTable     string
	RevisionTableFormat string
	MigrationsEngine    string

	ConnectTimeout string
	ConfigPath     string
	EnvName        string
}

// RegisterFlags registers the flags of the database, the revision table and the
// project.
func (o *Options) RegisterFlags(flags *pflag.FlagSet) {
	flags.StringVar(&o.DatabaseURL, DatabaseURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	dbcli.RegisterConnectTimeoutFlag(flags, &o.ConnectTimeout)
	dbcli.RegisterConfigFlag(flags, &o.ConfigPath)
	dbcli.RegisterEnvFlag(flags, &o.EnvName)
	dbcli.RegisterMigrationsSchemaFlag(flags, &o.MigrationsSchema)
	dbcli.RegisterMigrationsTableFlag(flags, &o.MigrationsTable)
	dbcli.RegisterRevisionTableFormatFlag(flags, &o.RevisionTableFormat)
}

// RegisterDirectoryFlags registers the flags of the migration directory. usage
// says what the command takes as one.
func (o *Options) RegisterDirectoryFlags(flags *pflag.FlagSet, usage string) {
	flags.StringVar(&o.MigrationsDir, MigrationsDirFlag, "", usage)
	flags.StringVar(&o.DirFormat, DirFormatFlag, string(migrationfile.DirFormatAuto), "Migration directory format: auto, ptah, or atlas")
	flags.StringVar(&o.AtlasEnv, AtlasEnvFlag, "", "Value exposed as .Env when rendering Atlas SQL template migrations")
}

// Read returns the settings a command registered itself, by the names the flags
// have here. A setting without a flag is empty.
func Read(flags *pflag.FlagSet) Options {
	value := func(name string) string {
		if flag := flags.Lookup(name); flag != nil {
			return flag.Value.String()
		}
		return ""
	}
	return Options{
		DatabaseURL: value(DatabaseURLFlag), MigrationsDir: value(MigrationsDirFlag),
		DirFormat: value(DirFormatFlag), AtlasEnv: value(AtlasEnvFlag),
		MigrationsSchema: value(dbcli.MigrationsSchemaFlagName), MigrationsTable: value(dbcli.MigrationsTableFlagName),
		RevisionTableFormat: value(dbcli.RevisionTableFormatFlagName), MigrationsEngine: value(dbcli.MigrationsEngineFlagName),
		ConnectTimeout: value(dbcli.ConnectTimeoutFlagName), ConfigPath: value(dbcli.ConfigFlagName), EnvName: value(dbcli.EnvFlagName),
	}
}

// ApplyProject takes each setting that no flag gave from the project. A setting
// that the command has no flag for is one it does not read, so the project's
// value is not one it can refuse. The storage engine has no project setting.
func (o *Options) ApplyProject(cmd *cobra.Command, project projectconfig.Config) error {
	if cmd.Flags().Lookup(MigrationsDirFlag) != nil {
		dir, err := dbcli.EffectiveMigrationDir(cmd, MigrationsDirFlag, o.MigrationsDir, project)
		if err != nil {
			return err
		}
		o.MigrationsDir = dir
	}
	for _, setting := range []struct {
		flag  string
		value *string
		field projectconfig.StringField
	}{
		{DatabaseURLFlag, &o.DatabaseURL, projectconfig.StringDatabaseURL},
		{DirFormatFlag, &o.DirFormat, projectconfig.StringMigrationFormat},
		{AtlasEnvFlag, &o.AtlasEnv, projectconfig.StringEnvName},
		{dbcli.MigrationsSchemaFlagName, &o.MigrationsSchema, projectconfig.StringMigrationRevisionsSchema},
		{dbcli.MigrationsTableFlagName, &o.MigrationsTable, projectconfig.StringMigrationRevisionsTable},
		{dbcli.RevisionTableFormatFlagName, &o.RevisionTableFormat, projectconfig.StringMigrationRevisionFormat},
		{dbcli.ConnectTimeoutFlagName, &o.ConnectTimeout, projectconfig.StringMigrationConnectTimeout},
	} {
		if cmd.Flags().Lookup(setting.flag) == nil {
			continue
		}
		*setting.value = dbcli.EffectiveString(cmd, setting.flag, *setting.value, project.StringValue(setting.field))
	}
	return nil
}

// RequireDatabase refuses a run that no flag and no project gave a database.
func (o *Options) RequireDatabase(project projectconfig.Config) error {
	if strings.TrimSpace(o.DatabaseURL) == "" {
		return dbcli.MissingProjectValue(project, errors.New("database URL is required"))
	}
	return nil
}

// RequireSource refuses a run that no flag and no project gave a database, or a
// migration directory.
func (o *Options) RequireSource(project projectconfig.Config) error {
	if err := o.RequireDatabase(project); err != nil {
		return err
	}
	if strings.TrimSpace(o.MigrationsDir) == "" {
		return dbcli.MissingProjectValue(project, errors.New("migrations directory is required"))
	}
	return nil
}

// Settings are the parsed values of [Options].
type Settings struct {
	DirFormat      migrationfile.DirFormat
	RevisionFormat migrator.RevisionTableFormat
	ConnectTimeout time.Duration
}

// Parse refuses a malformed value. Call it before the run fetches a source or
// connects, so a typo is reported as one.
func (o *Options) Parse() (Settings, error) {
	dirFormat, err := migrationfile.ParseDirFormat(o.DirFormat)
	if err != nil {
		return Settings{}, err
	}
	revisionFormat, err := migrateflags.ParseRevisionTableFormat(o.RevisionTableFormat)
	if err != nil {
		return Settings{}, err
	}
	timeout, err := dbcli.ParseConnectTimeout(o.ConnectTimeout)
	if err != nil {
		return Settings{}, err
	}
	return Settings{DirFormat: dirFormat, RevisionFormat: revisionFormat, ConnectTimeout: timeout}, nil
}

// Connect opens the target database within timeout. A failure is marked as one
// of the target, which a JSON document names as the kind of the error.
func Connect(ctx context.Context, databaseURL string, timeout time.Duration) (*dbschema.DatabaseConnection, error) {
	connectCtx, cancel := dbcli.ConnectContext(ctx, timeout)
	defer cancel()
	conn, err := dbschema.ConnectToDatabase(connectCtx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("error connecting to database: %w", errorkind.TargetConnection(err))
	}
	return conn, nil
}

// Session is how a command that runs migrations opens its target: with the
// lock and statement timeouts, which an engine can lack.
type Session struct {
	Cmd     *cobra.Command
	Project projectconfig.Config
	// Lock are the requests for the migration lock, made from the URL.
	Lock           migratelock.Requests
	DatabaseURL    string
	Timeouts       migrationfile.Timeouts
	ConnectTimeout time.Duration
}

// Connect refuses a timeout that the engine of the URL does not have, before it
// opens a connection, and opens the target.
func (s Session) Connect() (*dbschema.DatabaseConnection, error) {
	if err := s.timeoutRequest().DecideFromURL(s.Timeouts); err != nil {
		return nil, err
	}
	return Connect(s.Cmd.Context(), s.DatabaseURL, s.ConnectTimeout)
}

// Decide refuses what the server that answered cannot give: the migration lock
// or a timeout. Call it before any migrator call, because reading the status
// creates the revision table.
func (s Session) Decide(conn *dbschema.DatabaseConnection) error {
	if err := s.Lock.DecideSession(conn); err != nil {
		return err
	}
	server := conn.Info()
	return s.timeoutRequest().Decide(server.Dialect, server.Capabilities, s.Timeouts)
}

func (s Session) timeoutRequest() migratetimeout.Request {
	return migratetimeout.Request{
		Cmd:                 s.Cmd,
		LockFlag:            LockTimeoutFlag,
		StatementFlag:       StatementTimeoutFlag,
		LockFromConfig:      s.Project.StringValue(projectconfig.StringMigrationLockTimeout).Present,
		StatementFromConfig: s.Project.StringValue(projectconfig.StringMigrationStatementTimeout).Present,
		DBURL:               s.DatabaseURL,
	}
}
