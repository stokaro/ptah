// Package drift implements "ptah schema drift", which checks a live database
// for drift against the desired schema and signals divergence through its exit
// code.
package drift

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/config/projectconfig"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/schemaops"
	"ptah.run/internal/datamigrate"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/featurejson"
	"ptah.run/internal/invalidindex"
	"ptah.run/internal/routineloss"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/unmodelednote"
	"ptah.run/internal/unreadtables"
	"ptah.run/internal/viewrename"
	"ptah.run/migration/safety"
	"ptah.run/migration/schemadiff"
)

const (
	formatText          = "text"
	formatJSON          = "json"
	formatGitHubActions = "github-actions"

	severityAll         = "all"
	severityDestructive = "destructive"
)

var errDriftDetected = errors.New("schema drift detected")

const (
	// ContractVersion is the version of the document `schema drift --format
	// json` prints. It rises when a field changes meaning or leaves; a new
	// field a reader may ignore is not a new version, and neither is a new
	// error kind or finding category.
	ContractVersion = 1
	// Command is the command the document names.
	Command = "schema drift"
)

// NewDriftCommand returns the drift-check command.
func NewDriftCommand() *cobra.Command {
	var rootDirs []string
	var schemaFiles []string
	var schemaCmd string
	var schemaFormat string
	var dbURL string
	var format string
	var severity string
	var ignored []string
	var include []string
	var exclude []string
	var ignoreExtensions []string
	var useExitCode bool
	var connectTimeoutRaw string
	var schemasRaw string
	var configPath string
	var plainHTTP bool

	cmd := &cobra.Command{
		Use:           "drift",
		Short:         "Check live database drift against a desired schema",
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runDrift(cmd, runOptions{
				rootDirs:          rootDirs,
				schemaFiles:       schemaFiles,
				schemaCmd:         schemaCmd,
				schemaFormat:      schemaFormat,
				dbURL:             dbURL,
				format:            format,
				severity:          severity,
				ignored:           ignored,
				include:           include,
				exclude:           exclude,
				useExitCode:       useExitCode,
				connectTimeoutRaw: connectTimeoutRaw,
				schemasRaw:        schemasRaw,
				configPath:        configPath,
				plainHTTP:         plainHTTP,
				ignoreExtensions:  ignoreExtensions,
			})
		},
	}

	cmd.Flags().StringArrayVar(&rootDirs, "root-dir", nil, "Root directory to scan for Go entities (repeatable; multiple roots merge into one composite schema; defaults to ./)")
	cmd.Flags().StringArrayVar(&schemaFiles, "schema-file", nil, "SQL, YAML, HCL, DBML, or OCI desired-schema source (repeatable; combines with other sources)")
	cmd.Flags().StringVar(&schemaCmd, "schema-cmd", "", `External program whose stdout is the desired schema; run without a shell, split on whitespace. Example: "go run ./loader"`)
	cmd.Flags().StringVar(&schemaFormat, "schema-format", "sql", "Format of the --schema-cmd output: sql, hcl, or yaml")
	cmd.Flags().StringVar(&dbURL, "db-url", "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	cmd.Flags().StringVar(&format, "format", formatText, "Output format: text, json, github-actions")
	cmd.Flags().StringVar(&severity, "severity", severityAll, "Failing drift threshold: all or destructive")
	cmd.Flags().StringArrayVar(&ignored, "ignore", nil, "Ignore drift for a scope, for example tables=audit_log,auth.users")
	// One scope lists its names with commas, so PTAH_IGNORE holds one scope.
	if err := cmdflags.ReadEnvWhole(cmd.Flags(), "ignore"); err != nil {
		panic(err)
	}
	cmd.Flags().StringArrayVar(&include, "include", nil, "Schema objects to include in the check (Atlas-style selectors)")
	cmd.Flags().StringArrayVar(&exclude, "exclude", nil, "Schema objects to exclude from the check (Atlas-style selectors)")
	dbcli.RegisterURLScopedSchemasFlag(cmd.Flags(), &schemasRaw)
	cmd.Flags().BoolVar(&useExitCode, "exit-code", true, "Return 1 when drift exceeds --severity; errors still return 2")
	cmd.Flags().StringVar(
		&connectTimeoutRaw,
		dbcli.ConnectTimeoutFlagName,
		dbcli.DefaultConnectTimeout.String(),
		"Maximum time to wait when establishing the initial database connection (for example 5s or 1m). Use 0 to disable the timeout.",
	)
	cmd.Flags().StringVar(&configPath, dbcli.ConfigFlagName, "", dbcli.ConfigFlagUsage())
	dbcli.RegisterIgnoreExtensionFlag(cmd.Flags(), &ignoreExtensions)
	dbcli.RegisterProjectEnvFlag(cmd.Flags())
	dbcli.RegisterPlainHTTPFlag(cmd.Flags(), &plainHTTP)
	dbcli.RegisterExternalSchemaOptInFlag(cmd.Flags())
	dbcli.RegisterSchemaCommandTimeout(cmd.Flags())

	cmdutil.ConfigureCommand(cmd)
	return cmd
}

type runOptions struct {
	rootDirs          []string
	schemaFiles       []string
	schemaCmd         string
	schemaFormat      string
	dbURL             string
	format            string
	severity          string
	ignored           []string
	include           []string
	exclude           []string
	useExitCode       bool
	connectTimeoutRaw string
	schemasRaw        string
	configPath        string
	plainHTTP         bool
	ignoreExtensions  []string
}

type driftReport struct {
	ContractVersion  int              `json:"contract_version"`
	Command          string           `json:"command"`
	Drift            bool             `json:"drift"`
	Failed           bool             `json:"failed"`
	FailureThreshold string           `json:"failure_threshold"`
	HighestSeverity  safety.Severity  `json:"highest_severity"`
	Dialect          string           `json:"dialect,omitempty"`
	Sources          string           `json:"sources,omitempty"`
	DatabaseURL      string           `json:"database_url,omitempty"`
	// IgnoredTables are the tables --ignore left out of the check, by the name
	// the comparison has for them. An --ignore entry that names no table is in
	// UnmatchedIgnore instead.
	IgnoredTables []string         `json:"ignored_tables,omitempty"`
	Findings      []safety.Finding `json:"findings,omitempty"`
	// Inventory counts each kind of object the comparison pairs on both sides,
	// within its scope, so a reader can tell three tables of forty differing
	// from three of three. It is present, possibly empty, on every report that
	// compared, and absent from an error report. It carries counts and no
	// names; see [safety.Inventory].
	Inventory []safety.InventoryEntry `json:"inventory,omitzero"`
	// Undecided names the declared objects the comparison withheld: the read
	// of the database did not describe their kind, so nothing checked whether
	// they exist. They count as one finding at warning severity, so a
	// threshold of all fails on them and destructive does not. Drift stays
	// false when they are all there is, because no difference was found, and
	// Failed says whether the check passed.
	Undecided schemadiff.Diagnostics `json:"undecided,omitzero"`
	// NotCompared names the objects the database holds of a kind Ptah does not
	// model, such as a MySQL event, and the kinds the read could not list. No
	// schema source can declare one and no comparison reads one, so they are not
	// findings: Drift and Failed say nothing about them, and the exit code does
	// not move. A PostgreSQL publication is among them while the desired schema
	// declares no publication, since the comparison then leaves every one
	// alone. It is here because a false Drift would otherwise read as a
	// comparison that covered them. It is absent when the read found none.
	NotCompared []catalog.UnmodeledObject `json:"not_compared,omitempty"`
	// NotPlanned names each PostgreSQL enum whose values stand in another order
	// than the schema declares, with both orders and how to ask for the change. A
	// plan leaves such an order as it is, so it is no finding: Drift and Failed
	// say nothing about it, and the exit code does not move. An order is absent
	// when the run asked for the change, which makes it a finding. Behind the
	// orders it names each index and generated column whose expression the
	// comparison could not decide, which no plan changes either.
	NotPlanned []string `json:"not_planned,omitempty"`
	// ManagedData names the declared reference tables whose live rows differ,
	// in counts. It is absent when every declared row is in place, so the
	// section appears only where there is something to act on, and it carries
	// no key, column or value: a caller that must not read row data reports
	// this drift without reading any.
	ManagedData *datamigrate.Summary  `json:"managed_data,omitempty"`
	Diff        *difftypes.SchemaDiff `json:"diff,omitempty"`
	// UnmatchedExclude are the exclude selectors that matched no object on
	// either side, as written, in the order the warning on standard error names
	// them. Such a selector left nothing out of the comparison, so an object
	// it was written for is compared, and its differences are findings. It is
	// absent when every selector matched and when there was none. Drift and
	// Failed say nothing about it, and the exit code does not move.
	UnmatchedExclude []string `json:"unmatched_exclude,omitempty"`
	// UnmatchedIgnore are the --ignore entries that named no table on either
	// side, under the rules of UnmatchedExclude.
	UnmatchedIgnore []string `json:"unmatched_ignore,omitempty"`
	// Error is what the text and workflow formats print for a run that
	// failed. The JSON format prints [errorkind.Failure] for that run instead
	// of a report.
	Error string `json:"-"`
}

func runDrift(cmd *cobra.Command, opts runOptions) error {
	if err := validateFormat(opts.format); err != nil {
		return fail(cmd, formatText, err)
	}
	if err := validateSeverity(opts.severity); err != nil {
		return fail(cmd, opts.format, err)
	}

	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return fail(cmd, opts.format, err)
	}
	commands, err := dbcli.ResolveExternalSchemaCommands(
		cmd,
		opts.schemaCmd,
		opts.schemaFormat,
		projectCfg,
	)
	if err != nil {
		return fail(cmd, opts.format, err)
	}
	dbURL := dbcli.EffectiveString(
		cmd,
		"db-url",
		opts.dbURL,
		projectCfg.StringValue(projectconfig.StringDatabaseURL),
	)

	if dbURL == "" {
		return fail(cmd, opts.format, dbcli.MissingProjectValue(projectCfg, errors.New("database URL is required")))
	}

	ignoredTables, err := parseIgnoredTables(opts.ignored)
	if err != nil {
		return fail(cmd, opts.format, err)
	}
	connectTimeout, err := dbcli.ProjectConnectTimeout(cmd, opts.connectTimeoutRaw, projectCfg)
	if err != nil {
		return fail(cmd, opts.format, err)
	}
	schemas, err := dbcli.EffectiveSchemas(cmd, opts.schemasRaw, projectCfg.SchemasValue(), dbURL)
	if err != nil {
		return fail(cmd, opts.format, err)
	}

	runtime, err := engineruntime.Resolve(cmd.Context(), engineruntime.DatabaseURL(dbURL))
	if err != nil {
		return fail(cmd, opts.format, err)
	}
	exclude, excludeSources, err := dbcli.EffectiveExclude(cmd, "exclude", opts.exclude, projectCfg, runtime.Selections())
	if err != nil {
		return fail(cmd, opts.format, err)
	}
	include, includeSource, err := dbcli.EffectiveInclude(cmd, "include", opts.include, projectCfg, runtime.Selections())
	if err != nil {
		return fail(cmd, opts.format, err)
	}
	historyTables, err := dbcli.HistoryTables(projectCfg)
	if err != nil {
		return fail(cmd, opts.format, err)
	}
	source, err := dbcli.SchemaSourceOptions(cmd, projectCfg, dbcli.SchemaInputs{
		RootDirs: opts.rootDirs, SchemaFiles: opts.schemaFiles, Commands: commands,
		Owners: runtime, PlainHTTP: opts.plainHTTP,
	})
	if err != nil {
		return fail(cmd, opts.format, err)
	}
	result, err := schemaops.Compare(cmd.Context(), schemaops.CompareOptions{
		Runtime: runtime, Source: source,
		DatabaseURL:    dbURL,
		ConnectTimeout: connectTimeout,
		IgnoredTables:  ignoredTables,
		Schemas:        schemas,
		Include:        include,
		IncludeSource:  includeSource,
		Exclude:        exclude,
		ExcludeSources: excludeSources,
		HistoryTables:  historyTables,
		Diagnostics:    cmd.ErrOrStderr(),
		ManagedData:    true,
		IgnoredExtensions: dbcli.CompareOptionsIgnoringExtensions(
			cmd, opts.ignoreExtensions, projectCfg, nil,
		).IgnoredExtensions,
		DiffPolicy: atlasschema.ProjectDiffPolicy(projectCfg),
		// Drift reads what `schema compare` and `schema apply` read, a whole
		// MySQL or MariaDB server included, so its findings are the changes
		// apply would make.
		WholeServer: true,
	})
	if err != nil {
		return fail(cmd, opts.format, err)
	}

	undecidednote.Report(cmd.Context(), cmd.ErrOrStderr(), result.Undecided, "the database", "the desired schema")
	schemascope.WarnUndescribed(cmd.ErrOrStderr(), result.Undescribed)
	schemacompare.ReportUndecidedExpressions(cmd.ErrOrStderr(), result.Diff.UndecidedExpressions)
	unreadtables.ReportDeclared(cmd.ErrOrStderr(), result.Diff.KeptTablesDeclared)
	viewrename.Report(cmd.ErrOrStderr(), result.Diff, result.Dialect)
	routineloss.Report(cmd.ErrOrStderr(), result.Diff, result.Dialect)
	// The report counts the replaced index, and only this says that its
	// definition is the declared one.
	invalidindex.ReportReplaced(cmd.ErrOrStderr(), result.Diff.InvalidIndexesReplaced)
	report := assessDrift(result, opts.severity, opts.useExitCode)

	// The report is the answer, not a diagnostic, so it goes to stdout whether
	// or not there is drift. It went to stderr when there was, which put the
	// document on the error stream in exactly the case a reader runs this for:
	// `--format json` piped to a parser produced an EMPTY stdout on a drifted
	// database, and the parser saw "no output" rather than "drift".
	//
	// The sibling verb settles it: `migrations status --json --exit-code`
	// writes its document to stdout and exits 1. Both are the same contract --
	// exit 1 is an expected negative result, per docs/exit_codes.md -- so both
	// put the document in the same place (stokaro/ptah#852).
	if err := writeReport(cmd.Context(), cmd.OutOrStdout(), opts.format, report, runtime.Codecs()); err != nil {
		return fail(cmd, formatText, err)
	}
	if report.Failed {
		return exitcode.New(1, errDriftDetected)
	}
	return nil
}

// assessDrift grades one comparison into the report the command prints.
//
// The row findings join the schema findings in one list, so the severity
// threshold, the text report and the workflow annotations read row drift
// through the code that already reads structural drift. A database whose
// structure matches and whose declared rows were edited by hand is drift, and
// the check exists to say so.
//
// The declared objects the read could not check join the list the same way. A
// comparison that did not look is not a database that matches, so the check
// does not pass on one at the default threshold.
//
// [FindingCategories] lists the categories of the same three producers, so a
// producer added here belongs there too.
func assessDrift(
	result *schemaops.CompareResult,
	severity string,
	useExitCode bool,
) driftReport {
	findings := append(safety.ClassifySchemaDiff(result.Diff), managedDataFindings(result.DataDrift)...)
	findings = append(findings, undecidednote.Findings(result.Undecided)...)
	highest := safety.Highest(findings)
	hasDrift := result.Diff.HasChanges() || result.DataDrift.HasChanges()
	unproven := hasDrift || !result.Undecided.Empty()
	return driftReport{
		ContractVersion:  ContractVersion,
		Command:          Command,
		Drift:            hasDrift,
		Failed:           useExitCode && unproven && shouldFailDrift(highest, severity),
		FailureThreshold: severity,
		HighestSeverity:  highest,
		Dialect:          result.Dialect,
		Sources:          result.Sources,
		DatabaseURL:      result.DatabaseURL,
		IgnoredTables:    result.IgnoredTables,
		Findings:         findings,
		Inventory:        safety.Inventory(result.Diff),
		Undecided:        result.Undecided,
		NotCompared:      result.NotCompared(),
		NotPlanned:       slices.Concat(enumrebuild.KeptOrders(result.Diff), atlasschema.UndecidedExpressionReasons(result.Diff.UndecidedExpressions)),
		ManagedData:      driftedManagedData(result.DataDrift),
		Diff:             reportDiff(result.Diff),
		UnmatchedExclude: result.UnmatchedExclude,
		UnmatchedIgnore:  result.UnmatchedIgnore,
	}
}

// managedDataFindings returns the row-drift findings the comparison produced.
// A comparison that did not run, and one that found every declared row in
// place, both contribute nothing.
func managedDataFindings(summary *datamigrate.Summary) []safety.Finding {
	if summary == nil {
		return nil
	}
	return summary.Findings
}

// driftedManagedData returns the section the report carries: the summary when
// rows drifted, and nothing when they did not. A section listing no table on
// every clean run is noise a reader learns to skip, and skipping it is how the
// one run that lists a table gets missed.
func driftedManagedData(summary *datamigrate.Summary) *datamigrate.Summary {
	if summary.HasChanges() {
		return summary
	}
	return nil
}

// fail reports err in format and returns the error the command exits with.
//
// Under --format json the failure is a document on standard output, where the
// report would have been, and the command's error line goes to standard error
// the way every other verb prints it. A reader tells the two documents apart
// by the error object, which a report never carries. The workflow format
// prints the failure on standard error as a workflow command, and the text
// format prints the error line every other native verb prints, through
// [cmdutil.Fail].
func fail(cmd *cobra.Command, format string, err error) error {
	err = dburldisplay.RedactRecordedError(cmd.Context(), err)
	switch format {
	case formatJSON:
		if writeErr := writeFailure(cmd.OutOrStdout(), err); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		return err
	case formatGitHubActions:
		report := driftReport{
			Failed:           true,
			FailureThreshold: severityAll,
			HighestSeverity:  safety.Safe,
			Error:            err.Error(),
		}
		// An error report carries no diff, so it needs no feature codecs.
		_ = writeReport(context.Background(), cmd.ErrOrStderr(), format, report, schemaext.Registry{})
		return exitcode.New(2, err)
	default:
		return cmdutil.Fail(cmd, err)
	}
}

// NewFailureDocument is what `schema drift --format json` prints when it
// fails with err.
func NewFailureDocument(err error) errorkind.Failure {
	return errorkind.NewFailure(ContractVersion, Command, err)
}

func writeFailure(w io.Writer, err error) error {
	document, marshalErr := json.MarshalIndent(NewFailureDocument(err), "", "  ")
	if marshalErr != nil {
		return marshalErr
	}
	_, writeErr := w.Write(append(document, '\n'))
	return writeErr
}

func validateFormat(format string) error {
	switch format {
	case formatText, formatJSON, formatGitHubActions:
		return nil
	default:
		return fmt.Errorf("invalid --format value %q: expected text, json, or github-actions", format)
	}
}

func validateSeverity(severity string) error {
	switch severity {
	case severityAll, severityDestructive:
		return nil
	default:
		return fmt.Errorf("invalid --severity value %q: expected all or destructive", severity)
	}
}

func parseIgnoredTables(values []string) ([]string, error) {
	seen := make(map[string]struct{})
	for _, value := range values {
		key, raw, ok := strings.Cut(value, "=")
		if !ok || strings.TrimSpace(key) != "tables" {
			return nil, fmt.Errorf("invalid --ignore value %q: expected tables=name[,name...]", value)
		}
		for name := range strings.SplitSeq(raw, ",") {
			name = strings.TrimSpace(name)
			if name != "" {
				seen[name] = struct{}{}
			}
		}
	}

	tables := make([]string, 0, len(seen))
	for table := range seen {
		tables = append(tables, table)
	}
	slices.Sort(tables)
	return tables, nil
}

func shouldFailDrift(highest safety.Severity, severity string) bool {
	switch severity {
	case severityDestructive:
		return highest == safety.Destructive
	default:
		return true
	}
}

// writeReport writes the report in format. The JSON form encodes the owner
// changes of the diff through codecs, the registry of the runtime that
// compared the schemas.
func writeReport(ctx context.Context, w io.Writer, format string, report driftReport, codecs schemaext.Registry) error {
	switch format {
	case formatJSON:
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		return featurejson.Encode(ctx, codecs, schemaext.Desired, encoder, report)
	case formatGitHubActions:
		return writeGitHubActionsReport(w, report)
	default:
		return writeTextReport(w, report)
	}
}

func writeTextReport(w io.Writer, report driftReport) error {
	if _, err := fmt.Fprintln(w, textHeadline(report)); err != nil {
		return err
	}
	if !report.Drift && report.remark() == "" {
		return nil
	}
	if _, err := fmt.Fprintf(w, "Failure threshold: %s. Failing: %t.\n", report.FailureThreshold, report.Failed); err != nil {
		return err
	}
	if report.DatabaseURL != "" {
		if _, err := fmt.Fprintf(w, "Database: %s\n", report.DatabaseURL); err != nil {
			return err
		}
	}
	if len(report.IgnoredTables) > 0 {
		if _, err := fmt.Fprintf(w, "Ignored tables: %s\n", strings.Join(report.IgnoredTables, ", ")); err != nil {
			return err
		}
	}
	if err := writeManagedDataSection(w, report.ManagedData); err != nil {
		return err
	}
	if err := writeUndecidedSection(w, report.Undecided); err != nil {
		return err
	}
	if err := writeNotComparedSection(w, report.NotCompared); err != nil {
		return err
	}
	if err := writeNotPlannedSection(w, report.NotPlanned); err != nil {
		return err
	}
	if len(report.Findings) == 0 {
		return nil
	}
	_, err := fmt.Fprintln(w, "\nFindings:")
	if err != nil {
		return err
	}
	for _, finding := range report.Findings {
		if _, err := fmt.Fprintf(w, "- %s: %d (%s)\n", finding.Category, finding.Count, finding.Severity); err != nil {
			return err
		}
	}
	return nil
}

// textHeadline is the first line of the text report. A run that found no
// difference, withheld nothing and read every kind the database holds is the
// only one that says no drift was detected: with an undecided object the read did
// not look at something the desired schema declares, and with an object of a kind
// nothing compares the check did not cover what the database holds. Either way
// "no drift" would claim a check that did not run. An enum in another order is no
// drift, and the two schemas are not equal.
func textHeadline(report driftReport) string {
	switch {
	case report.Drift:
		return fmt.Sprintf("Schema drift detected (highest severity: %s).", report.HighestSeverity)
	case !report.Undecided.Empty():
		return fmt.Sprintf("No schema drift found, but %s (highest severity: %s).",
			undecidednote.Summary(report.Undecided), report.HighestSeverity)
	case report.remark() != "":
		return fmt.Sprintf("No schema drift found, but %s.", report.remark())
	default:
		return "No schema drift detected."
	}
}

// remark is what a report without drift has to say all the same, as a clause: an
// object the read could not check, one that nothing compares, an enum in another
// order, or an expression nobody could decide. It is empty for a database shown
// to match.
func (r driftReport) remark() string {
	switch {
	case !r.Undecided.Empty():
		return undecidednote.Summary(r.Undecided)
	case len(r.NotCompared) > 0:
		return unmodelednote.Summary(r.NotCompared)
	case len(enumrebuild.KeptOrders(r.Diff)) > 0:
		return "an enum has its values in another order"
	case len(r.NotPlanned) > 0:
		return "an expression could not be compared"
	default:
		return ""
	}
}

// writeUndecidedSection prints one line per declared object the comparison
// withheld. Standard error says why the read could not decide each one.
func writeUndecidedSection(w io.Writer, undecided schemadiff.Diagnostics) error {
	if undecided.Empty() {
		return nil
	}
	if _, err := fmt.Fprintln(w, "\nUndecided:"); err != nil {
		return err
	}
	for _, object := range undecidednote.Entries(undecided, "the database") {
		if _, err := fmt.Fprintf(w, "- %s %q\n", object.Kind, object.Name); err != nil {
			return err
		}
	}
	return nil
}

// writeNotComparedSection prints one line per object the comparison left out and
// why. Nothing compares one, so a reader has no other way to learn it is there.
func writeNotComparedSection(w io.Writer, objects []catalog.UnmodeledObject) error {
	if len(objects) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(w, "\nNot compared:"); err != nil {
		return err
	}
	for _, entry := range unmodelednote.Entries(objects) {
		if _, err := fmt.Fprintf(w, "- %s: %s\n", entry.Subject, entry.Reason); err != nil {
			return err
		}
	}
	return nil
}

// writeNotPlannedSection prints one line per enum the database holds in another
// order and per expression nobody could decide. No plan changes either, so the
// report is where a reader learns of it.
func writeNotPlannedSection(w io.Writer, kept []string) error {
	if len(kept) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(w, "\nNot planned:"); err != nil {
		return err
	}
	for _, reason := range kept {
		if _, err := fmt.Fprintf(w, "- %s\n", reason); err != nil {
			return err
		}
	}
	return nil
}

// writeManagedDataSection prints one line per declared table whose rows drifted.
// The counts say how much moved and the table says where; the values stay in
// the database, where a reader who wants them can go and look.
func writeManagedDataSection(w io.Writer, summary *datamigrate.Summary) error {
	if !summary.HasChanges() {
		return nil
	}
	if _, err := fmt.Fprintln(w, "\nManaged data:"); err != nil {
		return err
	}
	for _, table := range summary.Tables {
		if _, err := fmt.Fprintf(w, "- %s: %s\n", managedTableName(table), managedCounts(table)); err != nil {
			return err
		}
	}
	return nil
}

// managedTableName spells the table the way the annotation does: qualified when
// the declaration names a schema, bare when it leaves the connection's default.
func managedTableName(table datamigrate.TableDrift) string {
	return schemamodel.QualifyTableName(table.Schema, table.Table)
}

// managedCounts renders one table's volume. Every operation is printed,
// including the zeroes, so two tables' lines line up and a reader comparing
// runs is never looking at a column that moved.
func managedCounts(table datamigrate.TableDrift) string {
	return fmt.Sprintf("%d insert(s), %d update(s), %d delete(s)", table.Inserts, table.Updates, table.Deletes)
}

func writeGitHubActionsReport(w io.Writer, report driftReport) error {
	if report.Error != "" {
		_, err := fmt.Fprintf(w, "::error title=Ptah drift check failed::%s\n", escapeWorkflowCommand(report.Error))
		return err
	}
	if !report.Drift && report.remark() == "" {
		_, err := fmt.Fprintln(w, "::notice title=Ptah drift check::No schema drift detected")
		return err
	}

	level := "warning"
	if report.Failed || report.HighestSeverity == safety.Destructive {
		level = "error"
	}
	message := fmt.Sprintf(
		"%s; highest severity: %s; failure threshold: %s",
		annotationHeadline(report),
		report.HighestSeverity,
		report.FailureThreshold,
	)
	if _, err := fmt.Fprintf(w, "::%s title=Ptah schema drift::%s\n", level, escapeWorkflowCommand(message)); err != nil {
		return err
	}
	if report.ManagedData.HasChanges() {
		for _, table := range report.ManagedData.Tables {
			message := fmt.Sprintf("%s: %s", managedTableName(table), managedCounts(table))
			if _, err := fmt.Fprintf(w, "::%s title=Ptah managed data drift::%s\n", level, escapeWorkflowCommand(message)); err != nil {
				return err
			}
		}
	}
	for _, object := range undecidednote.Entries(report.Undecided, "the database") {
		message := fmt.Sprintf("%s %q could not be checked: %s", object.Kind, object.Name, object.Reason)
		if _, err := fmt.Fprintf(w, "::%s title=Ptah undecided object::%s\n", level, escapeWorkflowCommand(message)); err != nil {
			return err
		}
	}
	for _, entry := range unmodelednote.Entries(report.NotCompared) {
		message := fmt.Sprintf("%s: %s", entry.Subject, entry.Reason)
		if _, err := fmt.Fprintf(w, "::%s title=Ptah object not compared::%s\n", level, escapeWorkflowCommand(message)); err != nil {
			return err
		}
	}
	orders := len(enumrebuild.KeptOrders(report.Diff))
	for position, reason := range report.NotPlanned {
		subject := "enum order"
		if position >= orders {
			subject = "expression"
		}
		if _, err := fmt.Fprintf(w, "::notice title=Ptah %s not planned::%s\n", subject, escapeWorkflowCommand(reason)); err != nil {
			return err
		}
	}
	for _, finding := range report.Findings {
		message := fmt.Sprintf("%s: %d (%s)", finding.Category, finding.Count, finding.Severity)
		if _, err := fmt.Fprintf(w, "::%s title=Ptah drift finding::%s\n", level, escapeWorkflowCommand(message)); err != nil {
			return err
		}
	}
	return nil
}

// annotationHeadline opens the workflow annotation, for the reason
// [textHeadline] gives.
func annotationHeadline(report driftReport) string {
	if report.Drift {
		return "Schema drift detected"
	}
	return "No schema drift found, but " + report.remark()
}

func escapeWorkflowCommand(s string) string {
	replacer := strings.NewReplacer(
		"%", "%25",
		"\r", "%0D",
		"\n", "%0A",
	)
	return replacer.Replace(s)
}

// reportDiff keeps the role names a report publishes and leaves execution
// inputs in the plan. A formatter or log writer must never receive the
// password a role declaration carries, even if it bypasses MarshalJSON.
func reportDiff(diff *difftypes.SchemaDiff) *difftypes.SchemaDiff {
	if diff == nil {
		return nil
	}
	report := *diff
	report.RolesAdded = reportRoleNames(diff.RolesAdded)
	report.RolesRemoved = reportRoleNames(diff.RolesRemoved)
	report.RolesModified = slices.Clone(diff.RolesModified)
	for i := range report.RolesModified {
		report.RolesModified[i].Desired = schemamodel.Role{}
	}
	return &report
}

func reportRoleNames(roles difftypes.RoleChanges) difftypes.RoleChanges {
	if roles == nil {
		return nil
	}
	out := make(difftypes.RoleChanges, len(roles))
	for i := range roles {
		out[i].Name = roles[i].Name
	}
	return out
}
