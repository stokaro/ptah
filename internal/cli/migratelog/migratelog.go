// Package migratelog implements the native `ptah migrations log` command: it
// reads the append-only record of migration operations a database has seen.
//
// The revision table answers what is applied; this answers what happened. A
// completed rollback deletes the revision row, so without this a database that
// was on version 43 yesterday reads exactly like one that never reached it
// (stokaro/ptah#3406).
package migratelog

import (
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing/fstest"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/envbinding"
	"ptah.run/internal/jsonreport"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

const (
	dbURLFlag = "db-url"
	limitFlag = "limit"
	jsonFlag  = "json"
)

type options struct {
	dbURL               string
	limit               int
	jsonOutput          bool
	connectTimeout      string
	configPath          string
	envName             string
	migrationsSchema    string
	migrationsTable     string
	migrationsEngine    string
	revisionTableFormat string
}

// NewMigrateLogCommand returns the migrations log command.
func NewMigrateLogCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "log",
		Short: "Show the recorded history of migration operations",
		Long: `Show what happened to this database, newest first.

The log covers up, down, repair, set and baseline. Resume operations identify
the direction. The outcomes marked_no_sql and removed_no_sql record changes to
the history without executing migration SQL.

Each line is one attempt: when it started, which migration it was about (a
version, or R__<identity> for a repeatable migration), which direction it ran,
how it ended, and who the run said it was. An attempt whose process stopped
mid-flight has no outcome and is reported as undetermined, because a run that
was killed says nothing about whether its work landed. An attempt whose start
the log could not write shows its outcome and no start time.

This reads a log, not an audit trail. The table lives in the database it
describes and is writable by the account that runs migrations: whoever can
apply a migration can edit the record of having done so. The actor is recorded
with where the name came from, because a name a caller supplied and the user
the process ran as are different claims.

"ptah migrations status" remains the answer to where the database stands. This
command never decides that.`,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runMigrateLog(cmd, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	flags.IntVar(&opts.limit, limitFlag, 50, "Maximum attempts to show; 0 shows every recorded attempt")
	envbinding.BindAs(flags.Lookup(limitFlag), "log-limit")
	flags.BoolVar(&opts.jsonOutput, jsonFlag, false, "Output the log as JSON")
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterConfigFlag(flags, &opts.configPath)
	dbcli.RegisterEnvFlag(flags, &opts.envName)
	dbcli.RegisterMigrationsSchemaFlag(flags, &opts.migrationsSchema)
	dbcli.RegisterMigrationsTableFlag(flags, &opts.migrationsTable)
	dbcli.RegisterMigrationsEngineFlag(flags, &opts.migrationsEngine)
	dbcli.RegisterRevisionTableFormatFlag(flags, &opts.revisionTableFormat)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runMigrateLog(cmd *cobra.Command, opts options) error {
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.dbURL = dbcli.EffectiveString(cmd, dbURLFlag, opts.dbURL,
		projectCfg.StringValue(projectconfig.StringDatabaseURL))
	opts.migrationsSchema = dbcli.EffectiveString(cmd, dbcli.MigrationsSchemaFlagName,
		opts.migrationsSchema, projectCfg.StringValue(projectconfig.StringMigrationRevisionsSchema))
	opts.migrationsTable = dbcli.EffectiveString(cmd, dbcli.MigrationsTableFlagName,
		opts.migrationsTable, projectCfg.StringValue(projectconfig.StringMigrationRevisionsTable))
	opts.revisionTableFormat = dbcli.EffectiveString(cmd, dbcli.RevisionTableFormatFlagName,
		opts.revisionTableFormat, projectCfg.StringValue(projectconfig.StringMigrationRevisionFormat))
	connectTimeoutValue := dbcli.EffectiveString(cmd, dbcli.ConnectTimeoutFlagName,
		opts.connectTimeout, projectCfg.StringValue(projectconfig.StringMigrationConnectTimeout))

	if strings.TrimSpace(opts.dbURL) == "" {
		return cmdutil.Fail(cmd, dbcli.MissingProjectValue(projectCfg, fmt.Errorf("database URL is required")))
	}
	if opts.limit < 0 {
		return cmdutil.Fail(cmd, cmdflags.WithEnvSource(cmd.Flags(), fmt.Errorf("--%s must not be negative", limitFlag), limitFlag))
	}
	revisionFormat, err := migrateflags.ParseRevisionTableFormat(opts.revisionTableFormat)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(connectTimeoutValue)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), connectTimeout)
	defer cancel()
	conn, err := dbschema.ConnectToDatabase(connectCtx, opts.dbURL)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("error connecting to database: %w", err))
	}
	defer dbschema.CloseAndWarn(conn)

	// The log is revision-table state, so this command registers no
	// migrations: an empty filesystem keeps it from reading a directory it
	// never uses, and from failing on one that happens to be malformed.
	mig, err := migrator.NewFSMigrator(conn, fstest.MapFS{})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	mig = mig.
		WithMigrationsTable(opts.migrationsSchema, opts.migrationsTable).
		WithMigrationsEngine(opts.migrationsEngine).
		// The same setting the writing commands read. A project that turned
		// the log off is told so here rather than shown an empty table, which
		// reads as a database nothing has ever happened to.
		WithMigrationLog(projectCfg.Migration.MigrationLogEnabled()).
		WithRevisionTableFormat(revisionFormat)

	attempts, err := mig.MigrationLog(cmd.Context(), opts.limit)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	for idx := range attempts {
		// The recorded error quotes the statement that failed.
		attempts[idx].Outcome.Error = dburldisplay.RedactRecordedText(cmd.Context(), attempts[idx].Outcome.Error)
	}
	if opts.jsonOutput {
		return writeJSON(cmd.OutOrStdout(), attempts)
	}
	return writeTable(cmd.OutOrStdout(), attempts)
}

// logRecord is the JSON shape one attempt is published as.
//
// It is a shape of this package's own rather than the migrator's two entries,
// because a consumer wants the attempt: when it started, how it ended, and
// whether anybody knows.
type logRecord struct {
	StartedAt    *time.Time `json:"started_at,omitempty"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
	RunID        string     `json:"run_id"`
	Operation    string     `json:"operation"`
	Version      int64      `json:"version"`
	Repeatable   string     `json:"repeatable,omitempty"`
	Outcome      string     `json:"outcome"`
	Undetermined bool       `json:"undetermined"`
	StartLost    bool       `json:"start_lost"`
	Actor        string     `json:"actor,omitempty"`
	ActorSource  string     `json:"actor_source"`
	ActorOrigin  string     `json:"actor_origin,omitempty"`
	RunReference string     `json:"run_reference,omitempty"`
	Checksum     string     `json:"checksum,omitempty"`
	Error        string     `json:"error,omitempty"`
}

// logDocument is what --json prints.
type logDocument struct {
	jsonreport.Header
	// Attempts are the log's attempts, newest first. The list is never null.
	Attempts []logRecord `json:"attempts"`
}

// logHeader names the document and the version of its contract.
var logHeader = jsonreport.Header{ContractVersion: 1, Command: "migrations log"}

func writeJSON(out io.Writer, attempts []migrator.MigrationLogAttempt) error {
	records := make([]logRecord, 0, len(attempts))
	for _, attempt := range attempts {
		records = append(records, newLogRecord(attempt))
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(logDocument{Header: logHeader, Attempts: records})
}

func newLogRecord(attempt migrator.MigrationLogAttempt) logRecord {
	entry := describingEntry(attempt)
	record := logRecord{
		RunID:        entry.RunID,
		Operation:    entry.Operation,
		Version:      entry.Version,
		Repeatable:   entry.Repeatable,
		Outcome:      string(attempt.Outcome.State),
		Undetermined: attempt.Undetermined(),
		StartLost:    attempt.StartLost(),
		Actor:        entry.Actor,
		ActorSource:  string(entry.ActorSource),
		ActorOrigin:  entry.ActorOrigin,
		RunReference: entry.RunReference,
		Checksum:     entry.Checksum,
		Error:        attempt.Outcome.Error,
	}
	if !attempt.StartLost() {
		started := attempt.Start.At
		record.StartedAt = &started
	}
	if !attempt.Undetermined() {
		finished := attempt.Outcome.At
		record.FinishedAt = &finished
	}
	return record
}

func writeTable(out io.Writer, attempts []migrator.MigrationLogAttempt) error {
	if len(attempts) == 0 {
		_, err := fmt.Fprintln(out, "No migration operations recorded.")
		return err
	}
	writer := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(writer, "STARTED\tVERSION\tOPERATION\tOUTCOME\tACTOR\tSOURCE")
	for _, attempt := range attempts {
		entry := describingEntry(attempt)
		fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t%s\t%s\n",
			startedLabel(attempt),
			versionLabel(entry),
			entry.Operation,
			outcomeLabel(attempt),
			actorLabel(entry.Actor),
			entry.ActorSource,
		)
	}
	return writer.Flush()
}

// describingEntry is the entry that says which migration an attempt was about:
// the start, or the outcome when the log lost the start. Both carry the same
// run, operation, version, actor and checksum.
func describingEntry(attempt migrator.MigrationLogAttempt) migrator.MigrationLogEntry {
	if attempt.StartLost() {
		return attempt.Outcome
	}
	return attempt.Start
}

// versionLabel names the migration an entry is about: its version, or for a
// repeatable migration the file name its identity comes from, without the
// extension.
func versionLabel(entry migrator.MigrationLogEntry) string {
	if entry.Repeatable != "" {
		return migrationfile.RepeatableFilePrefix + entry.Repeatable
	}
	return strconv.FormatInt(entry.Version, 10)
}

// startedLabel is when the attempt began, or a dash when the log lost the entry
// that recorded it. The zero time would read as an attempt from the year 1.
func startedLabel(attempt migrator.MigrationLogAttempt) string {
	if attempt.StartLost() {
		return "-"
	}
	return attempt.Start.At.UTC().Format(time.RFC3339)
}

// outcomeLabel names what happened, including the case where nobody knows.
func outcomeLabel(attempt migrator.MigrationLogAttempt) string {
	if attempt.Undetermined() {
		return "undetermined"
	}
	return string(attempt.Outcome.State)
}

func actorLabel(actor string) string {
	if actor == "" {
		return "-"
	}
	return actor
}
