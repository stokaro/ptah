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
	"testing/fstest"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/dbschema"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/cli/internal/revisiontarget"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/envbinding"
	"ptah.run/internal/jsonreport"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
)

const (
	dbURLFlag = "db-url"
	limitFlag = "limit"
)

type options struct {
	revisiontarget.Options

	limit      int
	jsonOutput bool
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
	opts.RegisterFlags(flags)
	flags.IntVar(&opts.limit, limitFlag, 50, "Maximum attempts to show; 0 shows every recorded attempt")
	envbinding.BindAs(flags.Lookup(limitFlag), "log-limit")
	outputformat.RegisterDocument(flags, &opts.jsonOutput, "the log")
	dbcli.RegisterMigrationsEngineFlag(flags, &opts.MigrationsEngine)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runMigrateLog(cmd *cobra.Command, opts options) error {
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.ConfigPath)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := opts.ApplyProject(cmd, projectCfg); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	if err := opts.RequireDatabase(projectCfg); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if opts.limit < 0 {
		return cmdutil.Fail(cmd, cmdflags.WithEnvSource(cmd.Flags(), fmt.Errorf("--%s must not be negative", limitFlag), limitFlag))
	}
	settings, err := opts.Parse()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	conn, err := revisiontarget.Connect(cmd.Context(), opts.DatabaseURL, settings.ConnectTimeout)
	if err != nil {
		return cmdutil.Fail(cmd, err)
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
		WithMigrationsTable(opts.MigrationsSchema, opts.MigrationsTable).
		WithMigrationsEngine(opts.MigrationsEngine).
		// The same setting the writing commands read. A project that turned
		// the log off is told so here rather than shown an empty table, which
		// reads as a database nothing has ever happened to.
		WithMigrationLog(projectCfg.Migration.MigrationLogEnabled()).
		WithRevisionTableFormat(settings.RevisionFormat)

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

// logDocument is what --format json prints.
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
