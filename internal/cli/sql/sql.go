// Package sql contains commands for standalone SQL files.
package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/schemamodel"
	"ptah.run/engine"
	"ptah.run/engine/builtin"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/cli/internal/providercommand"
	"ptah.run/internal/cli/internal/serverversion"
	"ptah.run/internal/flagvalue"
	"ptah.run/internal/jsonreport"
	"ptah.run/internal/lintdialect"
	"ptah.run/internal/lintnames"
	"ptah.run/internal/migrationlintreport"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/servertarget"
	"ptah.run/internal/sqllint"
	migrationlint "ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
)

const (
	formatText = "text"
	formatJSON = "json"
)

// sqlLintDialects is the one spelling of the list --dialect advertises. The
// flag's help and its refusal both read it, so the two cannot come to disagree
// about what this command takes. It is the list `ptah migrations lint` takes,
// and selected providers can register additional targets.
const sqlLintDialects = lintdialect.Expected

var errSQLLintFindings = errors.New("sql lint findings found")

// NewSQLCommand returns the standalone SQL command namespace.
func NewSQLCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "sql",
		Short: "Work with standalone SQL files",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	cmd.AddCommand(newSQLLintCommand())
	return cmd
}

func newSQLLintCommand() *cobra.Command {
	var dialect string
	var version string
	var format string
	var stdin bool
	var disabled []string
	var schema desiredSchema

	cmd := &cobra.Command{
		Use:   "lint [files...]",
		Short: "Lint standalone SQL files",
		Long: `Lint standalone SQL files using Ptah's SQL parser, AST, and
target capability presets.

With --provider-config or --provider-engine, the selected executable provider
splits each file and reports what every statement is, and the rules read that
report instead of parsing the SQL. --dialect then names one of the provider's
engines, and may be left out when it serves only one.

The rules know the tables the file itself creates. --schema-file and --root-dir
supply the declarations of the other tables, so an index on a column its table
does not have is found in a file that holds only the CREATE INDEX:

  ptah sql lint --dialect postgres --schema-file schema.sql index.sql

This command is intentionally separate from ptah migrations lint, which is
migration directory specific.`,
		Args:          cobra.ArbitraryArgs,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runSQLLint(cmd, sqlLintOptions{
				dialect:  dialect,
				version:  version,
				format:   format,
				stdin:    stdin,
				disabled: disabled,
				schema:   schema,
				files:    args,
			})
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&dialect, "dialect", "", "Target dialect: "+sqlLintDialects)
	serverversion.Register(flags, &version)
	outputformat.Register(flags, &format, formatText, "Output format: text or json")
	flags.BoolVar(&stdin, "stdin", false, "Read SQL from stdin")
	flags.StringArrayVar(&disabled, "disable", nil, "Disable rules by Ptah rule name or category, for example design/no-primary-key or naming (repeatable)")
	flags.StringArrayVar(&schema.files, "schema-file", nil,
		"SQL, YAML, HCL, DBML, or OCI desired-schema source that declares the tables the files name (repeatable)")
	flags.StringArrayVar(&schema.rootDirs, "root-dir", nil,
		"Directory of annotated Go entities that declare the tables the files name (repeatable)")
	dbcli.RegisterProjectVarFlag(flags)
	dbcli.RegisterPlainHTTPFlag(flags, &schema.plainHTTP)
	cmdutil.ConfigureCommandArgs(cmd, cobra.ArbitraryArgs)
	return providercommand.Configure(cmd, func(cmd *cobra.Command, err error) error {
		return writeSQLLintError(cmd, format, err.Error())
	})
}

type sqlLintOptions struct {
	dialect  string
	version  string
	format   string
	stdin    bool
	disabled []string
	schema   desiredSchema
	files    []string
}

// desiredSchema names the sources of the schema the linted SQL is read against.
type desiredSchema struct {
	files     []string
	rootDirs  []string
	plainHTTP bool
}

// load returns the declared schema, or nil when the run names no source.
func (s desiredSchema) load(cmd *cobra.Command, dialect string) (*schemamodel.Database, error) {
	if len(s.files) == 0 && len(s.rootDirs) == 0 {
		return nil, nil
	}
	owners, err := engineruntime.Resolve(cmd.Context(), engineruntime.Dialect(dialect))
	if err != nil {
		return nil, err
	}
	opts, err := dbcli.SchemaSourceOptions(cmd, projectconfig.Config{}, dbcli.SchemaInputs{
		RootDirs: s.rootDirs, SchemaFiles: s.files, Owners: owners, PlainHTTP: s.plainHTTP,
	})
	if err != nil {
		return nil, err
	}
	opts.Dialect = dialect
	return schemaload.LoadContext(cmd.Context(), opts)
}

// lintHeader names the JSON report and the version of its contract.
var lintHeader = jsonreport.Header{ContractVersion: 1, Command: "sql lint"}

type sqlLintReport struct {
	jsonreport.Header
	Failed bool `json:"failed"`
	// Dialect and Version describe the target the findings below were
	// produced against. Version is present only when it resolved: a value the
	// capability resolver could not identify never reaches this struct,
	// because a machine that reads a version here must be able to treat it as
	// the version that was applied.
	Dialect string `json:"dialect,omitempty"`
	Version string `json:"version,omitempty"`
	// VersionNote is set when Version resolved to something other than an
	// exact measured release line, and says what was planned instead.
	VersionNote string            `json:"version_note,omitempty"`
	Sources     []string          `json:"sources,omitempty"`
	Disabled    []string          `json:"disabled_rules,omitempty"`
	Findings    []sqllint.Finding `json:"findings"`
	Error       string            `json:"error,omitempty"`
}

func runSQLLint(cmd *cobra.Command, opts sqlLintOptions) error {
	format, err := flagvalue.OneOf("format", opts.format, formatText, formatJSON)
	if err != nil {
		return writeSQLLintError(cmd, formatText, err.Error())
	}
	opts.format = format
	if err := validateSQLLintOptions(opts); err != nil {
		return writeSQLLintError(cmd, opts.format, err.Error())
	}
	provider, provided := engineruntime.Selected(cmd.Context())
	var normalizedDialect string
	if provided {
		normalizedDialect, err = providedDialect(provider, opts.dialect)
	} else {
		normalizedDialect, err = builtInDialect(opts.dialect)
	}
	if err != nil {
		return writeSQLLintError(cmd, opts.format, err.Error())
	}

	// Resolved before the SQL is read so an unusable --server-version is reported as
	// the usage error it is, rather than behind whatever the first file has
	// to say for itself.
	target, err := servertarget.Resolve(normalizedDialect, opts.version)
	if err != nil {
		// The resolver's own sentence names the value, the dialect and the
		// remedy, and there are two of them — a value naming no server and a
		// value naming a different server than --dialect. Re-stating one here
		// is how the other comes to be reported as the wrong thing.
		return writeSQLLintError(cmd, opts.format,
			// Named from the constant, so the diagnostic cannot drift from
			// the flag the way it did while this command spelled it its own
			// way (stokaro/ptah#916).
			fmt.Sprintf("invalid --%s: %s", serverversion.FlagName, err))
	}

	sources, err := readSQLLintSources(cmd.InOrStdin(), opts)
	if err != nil {
		return writeSQLLintError(cmd, opts.format, err.Error())
	}

	severities, err := sqlLintSeverities(cmd.Context())
	if err != nil {
		return writeSQLLintError(cmd, opts.format, err.Error())
	}

	schema, err := opts.schema.load(cmd, normalizedDialect)
	if err != nil {
		return writeSQLLintError(cmd, opts.format, err.Error())
	}

	lintOpts := sqllint.Options{
		Dialect:       normalizedDialect,
		Version:       opts.version,
		Capabilities:  target.Capabilities,
		DisabledRules: opts.disabled,
		Severities:    severities,
		Schema:        schema,
	}
	if provided {
		lintOpts.Owner = provider
	} else {
		runtime, err := builtin.New()
		if err != nil {
			return writeSQLLintError(cmd, opts.format, err.Error())
		}
		lintOpts.SQL, lintOpts.Bodies = runtime.SQL(), runtime
	}
	var findings []sqllint.Finding
	for _, source := range sources {
		sourceFindings, err := sqllint.LintSource(cmd.Context(), source, lintOpts)
		if err != nil {
			return writeSQLLintError(cmd, opts.format, err.Error())
		}
		findings = append(findings, sourceFindings...)
	}
	if findings == nil {
		findings = make([]sqllint.Finding, 0)
	}

	report := sqlLintReport{
		Failed:      hasErrorFinding(findings),
		Dialect:     normalizedDialect,
		Version:     opts.version,
		VersionNote: target.Note,
		Sources:     sourceNames(sources),
		Disabled:    opts.disabled,
		Findings:    findings,
	}
	// The note goes to stderr in text mode whatever the outcome: it describes
	// the target rather than the SQL, so it must not be mistaken for a finding
	// on stdout, and it must still be visible on a clean run — a clean run
	// against an unmodeled server is exactly the case it exists to announce.
	if opts.format == formatText && report.VersionNote != "" {
		if _, err := fmt.Fprintf(cmd.ErrOrStderr(), "warning: %s\n", report.VersionNote); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	// Stdout whatever the outcome, as `ptah migrations lint` does: the exit
	// code carries the verdict, and a caller that redirects stdout gets the
	// report on the run that has findings.
	if err := writeSQLLintReport(cmd.OutOrStdout(), opts.format, report); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if report.Failed {
		return exitcode.New(1, errSQLLintFindings)
	}
	return nil
}

// validateSQLLintOptions refuses flags that cannot describe a run. The
// dialect is read afterwards, by builtInDialect or, when a provider serves the
// run, by providedDialect.
func validateSQLLintOptions(opts sqlLintOptions) error {
	if opts.version != "" && opts.dialect == "" {
		return fmt.Errorf("--%s requires --dialect", serverversion.FlagName)
	}
	if opts.stdin && len(opts.files) > 0 {
		return fmt.Errorf("--stdin cannot be combined with file arguments")
	}
	if !opts.stdin && len(opts.files) == 0 {
		return fmt.Errorf("at least one SQL file is required unless --stdin is set")
	}
	return nil
}

// builtInDialect is the canonical name of a dialect Ptah lints itself, empty
// when the run names none. Unregistered names fail before any file is read.
func builtInDialect(dialect string) (string, error) {
	normalized, ok := lintdialect.Canonical(dialect)
	if !ok {
		return "", fmt.Errorf("invalid --dialect value %q: expected %s", dialect, sqlLintDialects)
	}
	return normalized, nil
}

// providedDialect is the engine of the selected provider a run lints: the one
// --dialect names, by its name or an alias, or the provider's only engine when
// it names none. The built-in reading of a dialect never stands in for the
// provider's, so a name the provider does not serve is refused even where Ptah
// reads that dialect itself.
func providedDialect(provider *engine.Runtime, dialect string) (string, error) {
	targets := provider.Targets()
	if dialect == "" && len(targets) == 1 {
		dialect = targets[0]
	}
	selected, err := provider.ResolveTarget(dialect)
	if err != nil {
		return "", fmt.Errorf("--dialect must name an engine of the selected provider: %s", strings.Join(targets, ", "))
	}
	return selected.Name(), nil
}

func readSQLLintSources(stdin io.Reader, opts sqlLintOptions) ([]sqllint.Source, error) {
	if opts.stdin {
		data, err := io.ReadAll(stdin)
		if err != nil {
			return nil, fmt.Errorf("read stdin: %w", err)
		}
		return []sqllint.Source{{Name: "<stdin>", SQL: migrationfile.SQLText(string(data))}}, nil
	}

	sources := make([]sqllint.Source, 0, len(opts.files))
	for _, path := range opts.files {
		info, err := os.Stat(path)
		if err != nil {
			return nil, fmt.Errorf("SQL file %s: %w", path, err)
		}
		if info.IsDir() {
			return nil, fmt.Errorf("SQL file %s: is a directory", path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read SQL file %s: %w", path, err)
		}
		sources = append(sources, sqllint.Source{
			Name: filepath.ToSlash(path),
			// A file is read as the migrator reads one, so a byte order mark
			// at its start is not taken for SQL.
			SQL: migrationfile.SQLText(string(data)),
		})
	}
	return sources, nil
}

func writeSQLLintReport(w io.Writer, format string, report sqlLintReport) error {
	if format == formatJSON {
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		report.Header = lintHeader
		return encoder.Encode(report)
	}
	return writeSQLLintText(w, report)
}

func writeSQLLintText(w io.Writer, report sqlLintReport) error {
	if report.Error != "" {
		_, err := fmt.Fprintf(w, "error: %s\n", report.Error)
		return err
	}
	if len(report.Findings) == 0 {
		_, err := fmt.Fprintln(w, "No SQL lint findings.")
		return err
	}
	for _, finding := range report.Findings {
		if _, err := fmt.Fprintf(w, "%s:%d:%d: %s %s: %s\n",
			finding.File,
			finding.Line,
			finding.Column,
			finding.Severity,
			finding.Rule,
			finding.Message,
		); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(w, "\n%d finding(s).\n", len(report.Findings))
	return err
}

func writeSQLLintError(cmd *cobra.Command, format, msg string) error {
	if format == formatJSON {
		err := cmdutil.Fail(cmd, errors.New(msg))
		cmdutil.WriteJSONFailure(cmd, "sql lint", err)
		return err
	}
	w := cmd.ErrOrStderr()
	report := sqlLintReport{
		Failed:   true,
		Findings: make([]sqllint.Finding, 0),
		Error:    msg,
	}
	if err := writeSQLLintReport(w, format, report); err != nil {
		return exitcode.New(2, fmt.Errorf("%s; additionally failed to write error report: %w", msg, err))
	}
	return exitcode.New(2, errors.New(msg))
}

func hasErrorFinding(findings []sqllint.Finding) bool {
	for _, finding := range findings {
		if finding.Severity == sqllint.SeverityError {
			return true
		}
	}
	return false
}

func sourceNames(sources []sqllint.Source) []string {
	names := make([]string, 0, len(sources))
	for _, source := range sources {
		names = append(names, source.Name)
	}
	return names
}

// sqlLintSeverities reads the per-rule severities a committed policy sets for
// this linter.
//
// The same `.ptah-lint.yaml` the migration linter reads, and only the rows
// naming identifiers this linter reports: a project configures its rules in one
// file, and #1270 asks for severity "through the normal Ptah policy mechanism"
// rather than a second one invented here.
//
// The file is read from the working directory, which is where the migration
// linter finds it too. A missing file is not an error.
//
// migration/lint owns the format; sqllint takes a plain map, so the dependency
// stays here in the command rather than between the two libraries.
func sqlLintSeverities(ctx context.Context) (map[string]sqllint.Severity, error) {
	// The policy is validated against the bundled rules, as the migration
	// linter validates it: a gate rule or category no rule has is refused here too.
	// A policy naming an engine an executable provider serves is validated
	// against the runtime that provider joins, as the migration linter reads
	// it, since only that runtime knows the dialect.
	runtime, err := builtin.New()
	if err != nil {
		return nil, err
	}
	policy := os.DirFS(".")
	runtime, err = engineruntime.Serving(ctx, runtime, migrationlintreport.PolicyDialect(migrationlintreport.Options{FS: policy}, projectconfig.Config{}))
	if err != nil {
		return nil, err
	}
	cfg, err := migrationlint.LoadConfigFS(runtime, policy, migrationlint.ConfigFileName)
	if err != nil {
		return nil, err
	}
	return sqlLintSeveritiesFrom(cfg.Rules), nil
}

// sqlLintSeveritiesFrom resolves the `rules:` entries that set a severity to
// the rules this linter reports. A key is a rule name or a category; the more
// specific key wins, so a rule's name overrides its category. An entry for a rule only migration lint reports is left to
// migration lint.
func sqlLintSeveritiesFrom(rules map[string]migrationlint.RuleConfig) map[string]sqllint.Severity {
	severities := make(map[string]sqllint.Severity)
	for _, name := range sqllint.CatalogIDs() {
		keys := append(lintnames.ConfigKeys(name), lintnames.GroupKeys(name)...)
		for _, key := range keys {
			if rule, ok := rules[key]; ok && rule.Severity != "" {
				severities[name] = sqllint.Severity(rule.Severity)
				break
			}
		}
	}
	return severities
}
