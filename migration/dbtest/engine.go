package dbtest

import (
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/core/planext"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/builtinconnectors"
	"ptah.run/internal/connector"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/htmlstyle"
	migrationservices "ptah.run/internal/migratorext/builtin"
	"ptah.run/internal/sqlrunner"
	"ptah.run/migration/internal/dataset"
	"ptah.run/migration/internal/scratchdb"
	"ptah.run/migration/internal/shadowdb"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/seeder"
)

// Options configures a single [RunMigrationTest] invocation.
type Options struct {
	// IsolateEachCase gives serial cases independent databases even with
	// an explicit DBURL. Parallel cases already run in separate databases.
	IsolateEachCase bool
	// Runtime selects required feature conversion and comparison services.
	Runtime engine.SchemaRuntime
	// Cases are the test cases to run, in order.
	Cases []Case
	// MigrationsDir names the directory holding the migration files. Name it
	// whenever a case has a migrate_to step, including when MigrationsFS
	// supplies the bytes: [RunMigrationTest] refuses a run whose cases migrate
	// and that names no directory, before it reaches a database.
	MigrationsDir string
	// MigrationsFS is the immutable migration history used by every migrate_to
	// step. When nil, MigrationsDir is opened for compatibility with existing
	// embedders. Command callers should capture once, authorize that snapshot,
	// and pass it here so test steps cannot reopen different bytes.
	//
	// A non-nil MigrationsFS is the only source of migration bytes for the run.
	// MigrationsDir is not read from disk, which is what makes the authorized
	// snapshot authoritative.
	MigrationsFS fs.FS
	// RootDir is a directory of Go entity annotations describing the desired
	// schema. It is required only when a case has an apply_schema step.
	RootDir string
	// SeedDir is the default directory of seed files for seed steps that omit
	// their own [SeedStep.Dir].
	SeedDir string
	// AllowExternalCommands authorizes [ExternalStep]. It is false by default:
	// an external step names a program on the machine running the suite, which
	// is a larger authority than the rest of a test file has, so the run is
	// refused with [ErrExternalNotAuthorized] before any database is
	// provisioned unless the caller grants it.
	AllowExternalCommands bool
	// ExternalTimeout bounds each external step. Zero selects
	// [DefaultExternalTimeout]; a test file cannot change it.
	ExternalTimeout time.Duration
	// Parallelism bounds how many cases marked [Case.Parallel] run at once.
	// Zero reads the machine's GOMAXPROCS, which is the right default for a
	// suite and the wrong basis for anything that has to know how much
	// concurrency it got.
	Parallelism int
	// DBURL is an optional database URL to run the tests against. It must point
	// at a throwaway database, because tests mutate schema and data. When empty,
	// an ephemeral SQLite database is provisioned in a temporary directory and
	// removed afterwards.
	DBURL string
	// DirFormat selects how MigrationsDir is parsed. The zero value defaults to
	// the Ptah directory format (not the migrator's own "auto" default), so a
	// direct caller that wants format auto-detection must set it explicitly.
	DirFormat migrationfile.DirFormat
	// AtlasEnv is the .Env value for Atlas SQL template migrations.
	AtlasEnv string
	// RevisionsSchema places the revision table a migrate_to step writes in a
	// named schema instead of the connection's default one. It matters when the
	// throwaway database already holds a revision table the run must not touch,
	// or when the tests exist to prove that a deployment's revision schema is
	// the one the migrations expect. Empty keeps the connection default.
	RevisionsSchema string
	// Profile, when non-nil, measures the steps the cases mark with
	// [Step.Profile]; see [ProfileOptions] for what it measures, where it
	// runs, and what it refuses. Nil runs the tests exactly as without the
	// field, and the report carries no profile.
	Profile *ProfileOptions
}

// Report is the outcome of a [RunMigrationTest] or [RunSchemaTest] run.
type Report struct {
	Cases []CaseResult

	// kind labels the report header ("MIGRATION" or "SCHEMA"). It defaults to
	// "MIGRATION" so a zero-value Report still renders sensibly.
	kind string
}

// CaseResult is the outcome of a single [Case]. Passed is true only when every
// executed step passed.
type CaseResult struct {
	Name   string       `json:"name"`
	Steps  []StepResult `json:"steps"`
	Passed bool         `json:"passed"`
	// CleanupFailed marks a case whose cleanup did not complete. It is
	// independent of Passed: a case can fail its body, its cleanup, or both,
	// and a reader deciding whether the database was left dirty needs the
	// second answer rather than the conjunction.
	CleanupFailed bool `json:"cleanup_failed,omitempty"`
	// Skipped marks a case the run did not execute. Passed is false for such a
	// case and [Report.Failed] ignores it, so a skip neither claims a proof that
	// was never attempted nor reddens a suite for declining to attempt it.
	Skipped bool `json:"skipped,omitempty"`
	// Profile is what a profiled run measured in this case. It is nil when
	// the run was not profiled or the case marks no step.
	Profile *CaseProfile `json:"profile,omitempty"`
	// ProfileFailed marks a case that broke a profile limit or requirement,
	// listed in [CaseProfile.Violations]. Passed is false for such a case even
	// when every step passed, so the run fails while the report keeps every
	// measurement.
	ProfileFailed bool `json:"profile_failed,omitempty"`
	// Warnings lists what went wrong around the case without deciding it:
	// a database the run created for the case and could not remove, or a
	// profile observer session that did not close. A warning does not fail
	// the case.
	Warnings []string `json:"warnings,omitempty"`
}

// StepResult is the outcome of a single [Step]. Detail carries a short
// human-readable explanation of the result, especially on failure.
type StepResult struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail,omitempty"`
	// Kind names an outcome a reader cannot infer from Passed and Detail.
	//
	// It is empty for an ordinary step, so a report of nothing but ordinary
	// steps is byte-identical to one from before the field existed. Two
	// outcomes are not ordinary and were indistinguishable without it: a
	// logged message, which reached no database and decided nothing, and a
	// failure a case expected, which passed BECAUSE something went wrong
	// (stokaro/ptah#2866).
	Kind StepKind `json:"kind,omitempty"`
	// Workload is what the traffic beside the step met. It is nil for a step
	// without a [Workload], and for one whose workload could not start.
	Workload *WorkloadResult `json:"workload,omitempty"`
}

// StepKind labels a step outcome that Passed alone describes wrongly.
type StepKind string

const (
	// StepKindLog marks a message recorded among the steps. It touched no
	// database and could not have failed, so counting it as a passing check
	// overstates what ran.
	StepKindLog StepKind = "log"
	// StepKindCaught marks an expected failure that occurred. The step passed
	// and the statement did not, and a reader scanning for what a case proved
	// needs to see which of the two happened.
	StepKindCaught StepKind = "caught"
	// StepKindCleanup marks a step that ran as part of the case's cleanup
	// rather than its body. The distinction is what lets a reader tell a case
	// that failed its check from one whose check passed and whose teardown did
	// not, which are different problems with different owners.
	StepKindCleanup StepKind = "cleanup"
)

// Failed reports whether any case failed.
func (r *Report) Failed() bool {
	for i := range r.Cases {
		if !r.Cases[i].Passed && !r.Cases[i].Skipped {
			return true
		}
	}
	return false
}

// Text renders a human-readable summary of the report: a header naming the
// report kind, a PASS/FAIL row per case with a row per executed step (carrying
// the step's detail when it has one), and a trailing totals line. Cases and
// steps render in execution order, and the rendering is deterministic for a
// given report. Consume [Report.JSON] where a machine reads the result.
func (r *Report) Text() string {
	var b strings.Builder
	kind := r.kind
	if kind == "" {
		kind = "MIGRATION"
	}
	fmt.Fprintf(&b, "=== %s TEST ===\n", kind)

	for i := range r.Cases {
		c := r.Cases[i]
		fmt.Fprintf(&b, "%s  case %q\n", c.StatusLabel(), c.Name)
		for j := range c.Steps {
			s := c.Steps[j]
			stepStatus := stepStatusLabel(s)
			label := s.Name
			if label == "" {
				label = "(unnamed step)"
			}
			if s.Detail != "" {
				fmt.Fprintf(&b, "    %s  %s %q — %s\n", stepStatus, s.noun(), label, s.Detail)
				continue
			}
			fmt.Fprintf(&b, "    %s  %s %q\n", stepStatus, s.noun(), label)
		}
		if c.Profile != nil {
			writeProfileText(&b, c.Profile)
		}
		for _, warning := range c.Warnings {
			fmt.Fprintf(&b, "    WARNING  %s\n", warning)
		}
	}

	tally := r.counts()
	fmt.Fprintf(&b, "\n%d cases, %d passed, %d failed, %d skipped\n",
		tally.total, tally.passed, tally.failed, tally.skipped)
	return b.String()
}

// Warnings returns every case's warnings, each prefixed with the case name,
// in case order. It is empty when no case has one.
func (r *Report) Warnings() []string {
	var warnings []string
	for i := range r.Cases {
		for _, warning := range r.Cases[i].Warnings {
			warnings = append(warnings, fmt.Sprintf("case %q: %s", r.Cases[i].Name, warning))
		}
	}
	return warnings
}

// Render renders the report in the named format: "" or "text" for the text
// summary, "json" for indented JSON, or "html" for a self-contained HTML page.
// An unknown format is an error.
func (r *Report) Render(format string) (string, error) {
	switch format {
	case "", "text":
		return r.Text(), nil
	case "json":
		return r.JSON()
	case "html":
		return r.HTML()
	default:
		return "", fmt.Errorf("unsupported report format %q: want text, json, or html", format)
	}
}

// reportKind returns the report's kind label, defaulting to "MIGRATION" so a
// zero-value Report still renders sensibly.
func (r *Report) reportKind() string {
	if r.kind == "" {
		return "MIGRATION"
	}
	return r.kind
}

// reportCounts is the case tally a summary line and both structured formats
// render. It is a struct rather than four results so the four cannot be
// swapped at a call site, which is the one mistake a reader of a summary line
// has no way to notice.
type reportCounts struct {
	total   int
	passed  int
	failed  int
	skipped int
}

// counts returns the total, passed, and failed case counts.
func (r *Report) counts() reportCounts {
	tally := reportCounts{total: len(r.Cases)}
	for i := range r.Cases {
		if r.Cases[i].Skipped {
			tally.skipped++
			continue
		}
		if r.Cases[i].Passed {
			tally.passed++
		}
	}
	tally.failed = tally.total - tally.passed - tally.skipped
	return tally
}

// StatusLabel is the word a report puts in front of this case.
//
// SKIP is its own answer rather than a decorated PASS: a skipped case proved
// nothing, and calling it passed is the report telling a reader that a check
// they are relying on ran.
func (c CaseResult) StatusLabel() string {
	if c.Skipped {
		return "SKIP"
	}
	if c.Passed {
		return "PASS"
	}
	return "FAIL"
}

// StatusClass is the CSS class the HTML report gives this case.
func (c CaseResult) StatusClass() string {
	return strings.ToLower(c.StatusLabel())
}

// StatusLabel is the word a report puts in front of this step. It is a method
// so the text renderer and the HTML template answer from one place rather than
// each deciding what a logged or caught step is called.
func (s StepResult) StatusLabel() string {
	return strings.TrimSpace(stepStatusLabel(s))
}

// StatusClass is the CSS class the HTML report gives this step, matching the
// label so a reader scanning colors and a reader scanning words agree.
func (s StepResult) StatusClass() string {
	switch {
	case s.Kind == StepKindLog:
		return "log"
	case s.Kind == StepKindCaught:
		return "caught"
	case s.Passed:
		return "pass"
	default:
		return "fail"
	}
}

// noun is what a report calls this step.
//
// A cleanup step keeps the ordinary PASS/FAIL word in the status column,
// because whether it worked is the same question as for any other step, and
// says which half of the case it belongs to here instead. Spending the status
// column on the distinction would cost the outcome, which is the fact a reader
// scans for.
func (s StepResult) noun() string {
	return s.Noun()
}

// Noun is what a report calls this step: a cleanup step or an ordinary one.
//
// It is exported because the HTML template needs it. Without it that report
// classified a step by outcome alone, so a failed cleanup and a failed check
// rendered identically -- and the word "cleanup" appeared there only when the
// step happened to be NAMED that, which is an accident of the `.test.hcl`
// translation rather than something the report says.
func (s StepResult) Noun() string {
	if s.Kind == StepKindCleanup {
		return "cleanup step"
	}
	return "step"
}

// stepStatusLabel is the word a text report puts in front of a step.
//
// A logged message is not a check that passed and a caught failure is not an
// ordinary success, so neither wears PASS: a reader counting PASS lines to see
// what a case proved would be counting a message among them.
func stepStatusLabel(step StepResult) string {
	switch {
	case step.Kind == StepKindLog:
		return "LOG   "
	case step.Kind == StepKindCaught:
		return "CAUGHT"
	case step.Passed:
		return "PASS  "
	default:
		return "FAIL  "
	}
}

// JSON renders the report as indented JSON: the kind, summary counts, and every
// case and step. It is stable enough to consume from CI tooling.
func (r *Report) JSON() (string, error) {
	tally := r.counts()
	// Normalize a nil case slice to an empty one so the JSON is always
	// "cases": [] rather than "cases": null, even for a zero-value Report built
	// directly by a library caller.
	cases := r.Cases
	if cases == nil {
		cases = make([]CaseResult, 0)
	}
	doc := struct {
		Kind    string       `json:"kind"`
		Total   int          `json:"total"`
		Passed  int          `json:"passed"`
		Failed  int          `json:"failed"`
		Skipped int          `json:"skipped"`
		Cases   []CaseResult `json:"cases"`
	}{
		Kind:    r.reportKind(),
		Total:   tally.total,
		Passed:  tally.passed,
		Failed:  tally.failed,
		Skipped: tally.skipped,
		Cases:   cases,
	}
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return "", fmt.Errorf("render JSON report: %w", err)
	}
	return string(out) + "\n", nil
}

// HTML renders the report as a self-contained HTML document.
//
// The document fetches nothing: its appearance is inlined from
// internal/htmlstyle, the same declaration the exported schema document and
// the migration safety report read, so a pass is the same green on all three.
//
// The shell is written directly and only the cases go through a template, so
// nothing trusted has to be handed to html/template as pre-escaped markup.
func (r *Report) HTML() (string, error) {
	tally := r.counts()
	body := struct {
		Kind    string
		Total   int
		Passed  int
		Failed  int
		Skipped int
		Cases   []CaseResult
	}{r.reportKind(), tally.total, tally.passed, tally.failed, tally.skipped, r.Cases}

	var b strings.Builder
	css := reportCSS
	if slices.ContainsFunc(r.Cases, func(c CaseResult) bool { return c.Profile != nil }) {
		css += profileCSS
	}
	b.WriteString(htmlstyle.Head(body.Kind+" test report", css))
	if err := reportHTMLTemplate.Execute(&b, body); err != nil {
		return "", fmt.Errorf("render HTML report: %w", err)
	}
	b.WriteString(htmlstyle.Footer("Rendered by Ptah from the test run. " +
		"This file is self-contained: opening it fetches nothing."))
	b.WriteString("</div></body>\n</html>\n")
	return b.String(), nil
}

// reportCSS is what this report adds to the shared appearance: the case and
// step list, which nothing else here has.
const reportCSS = `
.tag.pass { background: var(--ok-soft); border-color: transparent; color: var(--ok); }
.tag.fail { background: var(--danger-soft); border-color: transparent; color: var(--danger); }
.tag.caught { background: var(--warn-soft); border-color: transparent; color: var(--warn); }
.tag.skip, .tag.log { color: var(--text-mute); font-weight: 400; }
.case { border-top: 1px solid var(--border); padding: 12px 18px; }
.case:first-child { border-top: 0; }
.case-head { display: flex; align-items: baseline; gap: 10px; }
.case-name { font: 500 14px var(--mono); }
.steps { list-style: none; margin: 8px 0 0; padding: 0 0 0 2px; display: grid; gap: 5px; }
.steps li { display: flex; align-items: baseline; gap: 8px; font-size: 13.5px; }
.step-name { font-family: var(--mono); font-size: 13px; }
.noun { font: 500 10.5px var(--mono); letter-spacing: .08em; text-transform: uppercase; color: var(--text-mute); }
.detail { color: var(--text-mute); font-family: var(--mono); font-size: 12.5px; }
`

var reportHTMLTemplate = template.Must(template.Must(template.New("dbtest-report").Funcs(profileFuncs).
	Parse(profileTemplate)).Parse(`<body><div class="page">
<h1>{{.Kind}} test report</h1>
<div class="lede">Declarative cases, run against a database</div>
<div class="stats">
<div class="stat"><div class="stat-n">{{.Total}}</div><div class="stat-l">cases</div></div>
<div class="stat"><div class="stat-n">{{.Passed}}</div><div class="stat-l">passed</div></div>
<div class="stat"><div class="stat-n">{{.Failed}}</div><div class="stat-l">failed</div></div>
<div class="stat"><div class="stat-n">{{.Skipped}}</div><div class="stat-l">skipped</div></div>
</div>
<h2>Cases</h2>
<div class="card">
{{range .Cases}}
<div class="case">
  <div class="case-head">
    <strong class="tag {{.StatusClass}}">{{.StatusLabel}}</strong>
    <span class="case-name">{{.Name}}</span>
  </div>
  <ul class="steps">
    {{range .Steps}}
    <li>
      <span class="tag {{.StatusClass}}">{{.StatusLabel}}</span>
      <span class="noun">{{.Noun}}</span>
      <span class="step-name">{{.Name}}</span>
      {{if .Detail}}<span class="detail">{{.Detail}}</span>{{end}}
    </li>
    {{end}}
  </ul>{{if .Profile}}{{template "profile" .Profile}}{{end}}{{range .Warnings}}
  <div class="detail">WARNING {{.}}</div>{{end}}
</div>
{{end}}
</div>
`))

// RunMigrationTest runs the test cases in opts against a database and returns a
// report describing every case and step. A returned error indicates the run
// itself could not be set up (for example, the test cases are invalid or the
// database is unreachable), or the context is interrupted; ordinary assertion
// failures are captured in the report, not returned as an error, so callers
// should inspect [Report.Failed].
func RunMigrationTest(ctx context.Context, opts Options) (*Report, error) {
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return nil, err
	}
	if err := validateCasesForRun(opts.Cases, opts.SeedDir); err != nil {
		return nil, fmt.Errorf("invalid test cases: %w", err)
	}
	// An apply_schema step owns the variable, and a malformed value fails a run
	// without one too.
	if err := enumrebuild.CheckRequest(); err != nil {
		return nil, err
	}
	if !opts.AllowExternalCommands {
		if err := refuseExternalSteps(opts.Cases); err != nil {
			return nil, err
		}
	}
	if place, used := firstStepOfKind(opts.Cases, stepKindMigrateTo); used && strings.TrimSpace(opts.MigrationsDir) == "" {
		return nil, fmt.Errorf("%s: migrate_to requires a migrations directory", place)
	}
	isolation := isolationOf(opts.Profile != nil, opts.IsolateEachCase, opts.Cases)
	opts.Profile, opts.Cases = withImpliedProfile(opts.Profile, opts.Cases)
	if err := refuseUnprofilableRun(ctx, opts.Profile, opts.DBURL, opts.Cases); err != nil {
		return nil, err
	}
	if err := refuseUnservedWorkload(ctx, opts.DBURL, opts.Cases); err != nil {
		return nil, err
	}
	datasets, datasetEngine, err := openDatasets(ctx, opts.DBURL, opts.Cases)
	if err != nil {
		return nil, err
	}

	desiredSchema, err := desiredSchemaForMigrationCases(opts.Runtime.Annotations(), opts.RootDir, opts.Cases)
	if err != nil {
		return nil, err
	}

	dirFormat := opts.DirFormat
	if dirFormat == "" {
		dirFormat = migrationfile.DirFormatPtah
	}

	run := func(ctx context.Context, target caseTarget, c Case) (CaseResult, error) {
		r := &runner{
			runtime:         opts.Runtime,
			conn:            target.conn,
			url:             target.url,
			migrationsDir:   opts.MigrationsDir,
			migrationsFS:    opts.MigrationsFS,
			dirFormat:       dirFormat,
			atlasEnv:        opts.AtlasEnv,
			desiredSchema:   desiredSchema,
			seedDir:         opts.SeedDir,
			revisionsSchema: opts.RevisionsSchema,
			externalTimeout: opts.ExternalTimeout,
			datasets:        datasets,
			datasetEngine:   datasetEngine,
		}
		r.migrateTo = r.runMigrateTo
		r.applySchema = r.runApplySchema
		return r.runMigrationCase(ctx, opts.Profile, target.url, c)
	}
	// Migration tests need no per-database provisioning: each case applies its
	// own migrations via migrate_to.
	return runCases(ctx, runPlan{
		dbURL: opts.DBURL, kind: "MIGRATION", cases: opts.Cases, parallelism: opts.Parallelism,
		isolation: isolation,
	}, nil, run)
}

// caseRunner runs a single case against a freshly provisioned connection.
// Returning an error aborts the whole run: it signals the test bed itself could
// not be set up (for example, a desired schema that fails to render or apply),
// which is distinct from an ordinary assertion failure captured in the
// [CaseResult].
type caseRunner func(ctx context.Context, target caseTarget, c Case) (CaseResult, error)

// caseTarget is the database a case runs against: the connection its steps
// use, and the URL a second session opens it by. The URL is empty for a
// database that exists only behind its one connection.
type caseTarget struct {
	conn *dbschema.DatabaseConnection
	url  string
}

// runPlan says which cases run, where, and how they are isolated.
type runPlan struct {
	dbURL, kind string
	cases       []Case
	parallelism int
	isolation   isolation
}

// isolation says which cases run, one at a time, in a database of their own on
// the server the run names, whether or not they ask for parallel. The collector
// of a profile instruments only a database the run created, and a case measured
// while another runs beside it on the same server measures both.
type isolation int

const (
	// isolateParallel leaves that to the cases that ask for parallel.
	isolateParallel isolation = iota
	// isolateMeasured adds the cases with a step that carries limits of its own.
	// The others share the caller's database, as in a run without such a case.
	isolateMeasured
	// isolateEvery holds for every case.
	isolateEvery
)

// isolationOf reads the isolation of a run from the caller's wishes and its
// cases, before limits that the steps carry turn profiling on. A caller that asks
// for a profile gets a run that writes nothing into the database it names. Once a
// case asks for parallel, every case has a database of its own already.
func isolationOf(profile, each bool, cases []Case) isolation {
	parallel := anyParallel(cases)
	limited := func(c Case) bool { return !c.Skip && slices.ContainsFunc(c.Steps, Step.limited) }
	shared := func(c Case) bool { return !c.Skip && !limited(c) }
	switch {
	case profile, each && !parallel:
		return isolateEvery
	case !slices.ContainsFunc(cases, limited):
		return isolateParallel
	case parallel, !slices.ContainsFunc(cases, shared):
		return isolateEvery
	}
	return isolateMeasured
}

// provisionFunc sets up a freshly connected database once, before any case runs
// against it. It is called once per shared connection or once per ephemeral
// database.
type provisionFunc func(ctx context.Context, conn *dbschema.DatabaseConnection) error

// runCases drives every case with the database isolation both public entry
// points ([RunMigrationTest] and [RunSchemaTest]) share. An explicit database
// URL is a single throwaway the caller owns, so all cases share one connection
// and the caller is responsible for isolating them. The default (ephemeral) mode
// instead gives each case its own fresh SQLite database so cases cannot
// contaminate one another.
//
// provision, when non-nil, sets up a database once after it is connected and
// before any case runs against it: once per shared connection, or once per fresh
// ephemeral database. Schema tests use it to create the desired schema exactly
// once per database; migration tests pass nil because each case applies its own
// migrations.
func runCases(
	ctx context.Context,
	plan runPlan,
	provision provisionFunc,
	run caseRunner,
) (*Report, error) {
	dbURL, kind, cases, parallelism := plan.dbURL, plan.kind, plan.cases, plan.parallelism
	if plan.isolation == isolateEvery {
		return runIsolatedCases(ctx, plan, provision, run)
	}
	// A file that asks for parallel opts into per-case isolation, and that is
	// the whole of what `parallel` buys: each case gets a database of its own
	// on the server the URL names, created now and removed afterwards. Without
	// it an explicit URL keeps its documented behavior of one shared database,
	// a contract this does not change -- a file that never says `parallel`
	// never reaches that branch.
	if err := refuseParallelWithoutIsolation(ctx, cases, dbURL); err != nil {
		return nil, err
	}
	if anyParallel(cases) {
		return runParallelCases(ctx, kind, cases, dbURL, parallelism, provision, run)
	}
	if dbURL != "" {
		return runExplicitCases(ctx, plan, provision, run)
	}

	return runIsolatedCases(ctx, plan, provision, run)
}

// runIsolatedCases runs every case in document order, each in a database of
// its own: on the server plan.dbURL names, or an ephemeral SQLite database when
// plan names none.
func runIsolatedCases(ctx context.Context, plan runPlan, provision provisionFunc, run caseRunner) (*Report, error) {
	report := &Report{Cases: make([]CaseResult, 0, len(plan.cases)), kind: plan.kind}
	for i := range plan.cases {
		if plan.cases[i].Skip {
			report.Cases = append(report.Cases, skippedCaseResult(plan.cases[i]))
			continue
		}
		result, err := runEphemeralCase(ctx, plan.cases[i], plan.dbURL, provision, run)
		if err != nil {
			return nil, withWarnings(err, append(report.Cases, result))
		}
		report.Cases = append(report.Cases, result)
	}
	return report, nil
}

// withWarnings joins to err the warnings of the cases that ran, the failed one
// included. A run that ends in an error returns no report, and each warning
// names something the run left on the server, such as a database it could not
// drop; without this the error would be the only trace of the run, and it
// would not say so.
func withWarnings(err error, results []CaseResult) error {
	errs := []error{err}
	for _, warning := range (&Report{Cases: results}).Warnings() {
		errs = append(errs, leftover(warning))
	}
	return errors.Join(errs...)
}

// leftover is a warning in the error of a run.
type leftover string

func (l leftover) Error() string { return "warning: " + string(l) }

// LeftOnServer tells a caller that reports a canceled run in one word, as the
// command line does, that this part of the error is not about the cancellation.
func (l leftover) LeftOnServer() bool { return true }

func runExplicitCases(ctx context.Context, plan runPlan, provision provisionFunc, run caseRunner) (*Report, error) {
	database, err := shadowdb.Open(ctx, plan.dbURL, "")
	if err != nil {
		return nil, fmt.Errorf("connect to test database: %w", err)
	}

	report, runErr := runConnectedCases(ctx, database.Connection(), plan, provision, run)
	closeErr := database.Close()
	if closeErr != nil {
		closeErr = fmt.Errorf("close test database: %w", closeErr)
	}
	if err := errors.Join(runErr, closeErr); err != nil {
		return nil, err
	}
	return report, nil
}

// runConnectedCases runs the cases in document order on conn, the connection to
// the database plan.dbURL names, and each case the plan isolates in one of its own.
func runConnectedCases(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	plan runPlan,
	provision provisionFunc,
	run caseRunner,
) (*Report, error) {
	if provision != nil {
		if err := provision(ctx, conn); err != nil {
			return nil, err
		}
	}

	report := &Report{Cases: make([]CaseResult, 0, len(plan.cases)), kind: plan.kind}
	for _, c := range plan.cases {
		if c.Skip {
			report.Cases = append(report.Cases, skippedCaseResult(c))
			continue
		}
		var result CaseResult
		var err error
		if plan.isolation == isolateMeasured && c.measured() {
			result, err = runEphemeralCase(ctx, c, plan.dbURL, provision, run)
		} else {
			result, err = run(ctx, caseTarget{conn: conn, url: plan.dbURL}, c)
		}
		if err != nil {
			return nil, withWarnings(err, append(report.Cases, result))
		}
		report.Cases = append(report.Cases, result)
	}
	return report, nil
}

// skippedCaseResult is what a skipped case contributes to a report.
//
// It carries no steps, because none ran. A result that listed them as passed
// would put a proof in the report for statements the database never saw, which
// is worse than the case being absent.
func skippedCaseResult(c Case) CaseResult {
	return CaseResult{Name: c.Name, Skipped: true}
}

// runEphemeralCase runs one case against a fresh SQLite database that exists
// only for that case, so state created by one case is never visible to another.
func runEphemeralCase(
	ctx context.Context,
	c Case,
	baseURL string,
	provision provisionFunc,
	run caseRunner,
) (result CaseResult, err error) {
	// A base URL names a server rather than the database this case runs
	// against: the case gets one of its own there, created now and removed
	// afterwards.
	scratch, err := openScratch(ctx, baseURL)
	if err != nil {
		return CaseResult{}, err
	}
	// The drop runs on a context the run's cancellation does not reach. On
	// the canceled context it cannot connect, and the database the case
	// created would stay on the server. A drop that fails anyway leaves the
	// database there, and a warning of the case says so, in the report or in the
	// error of the run: the case's verdict stands, and the operator learns what
	// to remove by hand.
	defer func() {
		dropCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupGrace)
		defer cancel()
		if dropErr := scratch.Close(dropCtx); dropErr != nil {
			result.Name = c.Name
			result.Warnings = append(result.Warnings, dropErr.Error())
		}
	}()

	if c.Atlas != nil && c.Atlas.bindDev != nil {
		body, bindErr := c.Atlas.bindDev(scratch.URL())
		if bindErr != nil {
			return CaseResult{}, bindErr
		}
		c.Steps, c.Cleanup = body.steps, body.cleanup
		if err := validateCases([]Case{c}); err != nil {
			return CaseResult{}, err
		}
	}
	database, err := shadowdb.Open(ctx, scratch.URL(), "ptah-dbtest-*")
	if err != nil {
		return CaseResult{}, fmt.Errorf("connect to ephemeral test database: %w", err)
	}
	conn := database.Connection()

	var runErr error
	if provision != nil {
		runErr = provision(ctx, conn)
	}
	if runErr == nil {
		result, runErr = run(ctx, caseTarget{conn: conn, url: scratch.URL()}, c)
	}
	closeErr := database.Close()
	if closeErr != nil {
		closeErr = fmt.Errorf("close ephemeral test database: %w", closeErr)
	}
	return result, errors.Join(runErr, closeErr)
}

// runner executes steps against a single shared database connection.
type runner struct {
	shape   planext.StatementShape
	runtime engine.SchemaRuntime
	conn    *dbschema.DatabaseConnection
	// url opens another connection to the database of conn. It is empty for a
	// database that exists only behind its one connection.
	url string
	// warnings collects what went wrong around the steps without deciding
	// them.
	warnings []string
	// migrationSession lets migrate_to see the databases the case attached.
	migrationSession *dbschema.DatabaseConnection
	// operator is the handle exec and assert steps run on, and
	// releaseOperator releases it; see [runner.statements].
	operator        dbschema.OperatorStatements
	releaseOperator func() error
	// sessionLost is set in the cleanup of a canceled run, once the session of
	// the case is known to be gone. No other one takes its place.
	sessionLost bool
	// unopened is set when the session could not be opened, or the run was
	// canceled before a step of the case needed one.
	unopened      bool
	migrationsDir string
	migrationsFS  fs.FS
	dirFormat     migrationfile.DirFormat
	atlasEnv      string
	desiredSchema *schemamodel.Database
	seedDir       string
	// externalTimeout bounds one external step. Zero selects
	// [DefaultExternalTimeout].
	externalTimeout time.Duration
	// revisionsSchema is the schema the migrate_to migrator records revisions
	// in. Empty keeps the connection default.
	revisionsSchema string
	// migrateTo handles a migrate_to step. Migration tests wire it to
	// [runner.runMigrateTo]; schema tests wire it to a rejection because a schema
	// test applies a desired schema directly and has no migrations to move
	// between. It must be set before [runner.execStep] is called.
	migrateTo func(ctx context.Context, target string) (passed bool, detail string)
	// applySchema handles an apply_schema step.
	applySchema func(ctx context.Context) (passed bool, detail string)
	// resolveSchema and applyPlan handle the two steps a plan case adds. They
	// are nil for a run that never sees one; a case using the step then fails
	// with the reason rather than skipping the state it meant to establish
	// (stokaro/ptah#1211).
	resolveSchema func(ctx context.Context, conn *dbschema.DatabaseConnection, url string) (*schemamodel.Database, error)
	applyPlan     func(ctx context.Context, conn *dbschema.DatabaseConnection, url string) error

	// profiler measures the steps a profiled case marks, and is nil
	// otherwise.
	profiler *caseProfiler
	// lastRowsAffected and lastSeed describe the most recent exec and seed
	// step, for a profile's record of how the data was prepared.
	lastRowsAffected *int64
	lastSeed         *seeder.Result
	// datasets pin the datasets the run validated before its first case, by
	// manifest path, and datasetEngine loads them. Both are nil for a run
	// without a dataset step. lastDataset records the most recent load.
	datasets      map[string]dataset.Pin
	datasetEngine dataset.Engine
	lastDataset   *DatasetRecord
	// revisionTables names the tables the migrator of the last migrate_to
	// step keeps its history in, as the migrator quotes them. Their rows
	// record when each migration was applied, so a profile's fingerprint of
	// the prepared rows leaves them out.
	revisionTables []string
}

// runMigrationCase keeps SQLite's ATTACH and migrate_to on the same
// physical connection. An attachment names a database only on the session
// that created it. An in-memory database already has a single session.
func (r *runner) runMigrationCase(ctx context.Context, profile *ProfileOptions, url string, c Case) (CaseResult, error) {
	info := r.conn.Info()
	_, migrates := firstStepOfKind([]Case{c}, stepKindMigrateTo)
	if r.conn.SingleSession() || !info.Provider.IsZero() ||
		!migrationservices.Lookup(info.Dialect).PoolSessions || !migrates {
		return r.runProfiledCase(ctx, profile, url, c)
	}
	var result CaseResult
	err := r.conn.WithSession(ctx, func(session *dbschema.DatabaseConnection) error {
		r.migrationSession = session
		r.operator = session
		var runErr error
		result, runErr = r.runProfiledCase(ctx, profile, url, c)
		return runErr
	})
	return result, err
}

// runProfiledCase runs a case, measuring its marked steps when profile is
// non-nil and the case marks one. Every other case runs exactly as
// [runner.runCase] runs it.
func (r *runner) runProfiledCase(ctx context.Context, profile *ProfileOptions, url string, c Case) (CaseResult, error) {
	if profile == nil || !c.measured() {
		return r.runCase(ctx, c)
	}
	profiler, err := openCaseProfiler(ctx, profile, url)
	if err != nil {
		return CaseResult{}, err
	}
	r.profiler = profiler
	result, runErr := r.runCase(ctx, c)
	profiler.finish(&result)
	return result, runErr
}

func (r *runner) runCase(ctx context.Context, c Case) (CaseResult, error) {
	result := CaseResult{Name: c.Name, Passed: true, Steps: make([]StepResult, 0, len(c.Steps))}
	started := ctx.Err() == nil
	bodyErr := r.runCaseBody(ctx, c, &result)
	// A case that the run was canceled before has made nothing to clean up, and
	// its cleanup would remove what it finds under the same names.
	if started {
		r.runCaseCleanup(ctx, c, &result)
	}
	if err := ctx.Err(); err != nil && bodyErr == nil {
		bodyErr = fmt.Errorf("clean up test case %q: %w", c.Name, err)
	}
	r.finishSQL(ctx, &result)
	result.Warnings = append(result.Warnings, r.warnings...)
	if err := errors.Join(bodyErr, r.releaseStatements()); err != nil {
		return result, err
	}
	return result, nil
}

// statements holds a physical SQL session through the final cleanup step.
// A pool can discard an open transaction between calls. A single-session
// database already uses one connection and other steps need its pool too.
func (r *runner) statements(ctx context.Context) (dbschema.OperatorStatements, error) {
	if r.sessionLost {
		return nil, errors.New("the session of the case is gone")
	}
	if r.operator != nil {
		return r.operator, nil
	}
	operator, release, err := r.conn.OperatorStatements()
	if err != nil {
		return nil, err
	}
	if r.conn.SingleSession() {
		r.operator, r.releaseOperator = operator, release
		return operator, nil
	}
	pool, ok := operator.(interface {
		Conn(context.Context) (*sql.Conn, error)
	})
	if !ok {
		return nil, errors.Join(errors.New("the case needs a single SQL session"), release())
	}
	session, err := pool.Conn(ctx)
	if err != nil {
		r.unopened = true
		return nil, errors.Join(err, release())
	}
	r.operator = session
	r.releaseOperator = func() error {
		return errors.Join(sqlrunner.Discard(session, "database test case"), release())
	}
	return session, nil
}

// finishSQL checks the engine's transaction state even after a failed step.
// The case fails if its cleanup forgot to close an explicit transaction.
func (r *runner) finishSQL(ctx context.Context, result *CaseResult) {
	if r.operator == nil {
		return
	}
	service, _ := builtinconnectors.Registry().Lookup(r.conn.Info().Dialect)
	cleanup, ok := service.(interface {
		RollbackOperatorTransaction(context.Context, connector.OperatorSession) (bool, error)
	})
	if !ok {
		return
	}
	detached, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupGrace)
	defer cancel()
	rolledBack, err := cleanup.RollbackOperatorTransaction(detached, r.operator)
	if err == nil && !rolledBack {
		return
	}
	detail := "the case left a transaction open. Ptah rolled it back"
	if err != nil {
		detail = fmt.Sprintf("check and roll back the case transaction: %v", err)
	}
	result.Steps = append(result.Steps, StepResult{Kind: StepKindCleanup, Name: "transaction", Detail: detail})
	result.Passed = false
	result.CleanupFailed = true
}

// releaseStatements releases the handle [runner.statements] opened, if any.
func (r *runner) releaseStatements() error {
	if r.releaseOperator == nil {
		return nil
	}
	release := r.releaseOperator
	r.operator, r.releaseOperator = nil, nil
	return release()
}

// query runs an assert step's query on the case's statement handle.
func (r *runner) query(ctx context.Context, query string) (*sql.Rows, error) {
	statements, err := r.statements(ctx)
	if err != nil {
		return nil, err
	}
	return statements.QueryContext(ctx, query)
}

// runCaseBody runs the steps the author wrote, stopping at the first failure.
//
// A returned error is the run aborting rather than the case failing, and the
// caller still runs cleanup before propagating it -- which is the whole reason
// this is a separate function rather than an early return.
func (r *runner) runCaseBody(ctx context.Context, c Case, result *CaseResult) error {
	for i := range c.Steps {
		step := c.Steps[i]
		outcome := r.runStep(ctx, i+1, step)
		result.Steps = append(result.Steps, outcome)
		if err := ctx.Err(); err != nil {
			result.Passed = false
			return fmt.Errorf("run test case %q: %w", c.Name, err)
		}
		if !outcome.Passed {
			// Stop at the first failure: later steps almost always depend on the
			// state the failed step was supposed to establish, so running them
			// would produce noise rather than signal.
			result.Passed = false
			return nil
		}
	}
	return nil
}

// runStep runs one step of the body, beside its workload when it has one, and
// measures it when the run profiles it.
func (r *runner) runStep(ctx context.Context, index int, step Step) StepResult {
	profiled := r.profiler != nil && step.measured()
	perform := func(started, ended func()) (passed bool, detail string) {
		run := func(ctx context.Context) (bool, string) {
			started()
			defer ended()
			return r.execStep(ctx, step)
		}
		if profiled {
			return r.profiler.measure(ctx, index, step, run)
		}
		return run(ctx)
	}
	outcome := StepResult{Name: step.Name}
	if step.Workload == nil {
		outcome.Passed, outcome.Detail = perform(func() {}, func() {})
	} else {
		if profiled {
			// The workload writes rows, and the fingerprint is of the rows the
			// case prepared.
			r.profiler.finishPreparation(ctx)
		}
		outcome.Passed, outcome.Detail, outcome.Workload = r.runWorkload(ctx, step.Workload, perform)
	}
	if r.profiler != nil && !profiled {
		r.profiler.recordPreparation(index, step, outcome.Passed, r)
	}
	outcome.Kind = stepOutcomeKind(step, outcome)
	return outcome
}

// cleanupGrace bounds a cleanup that runs after the caller has already given
// up. It is short because the work is a handful of statements against a
// database the run is holding open, and unbounded teardown on a canceled run is
// how a test suite stops being interruptible.
const cleanupGrace = 30 * time.Second

// runCaseCleanup runs the case's cleanup steps in reverse written order.
//
// Reverse order is what makes a cleanup written beside the setup it undoes
// correct without the author thinking about it: the last thing created is the
// first thing removed.
//
// Every step runs even when an earlier one failed, which is the opposite of the
// body's rule and deliberately so. A cleanup exists to release something, and
// stopping at the first failure would leave everything after it held -- a
// dropped table is not a reason to skip dropping the next one.
//
// A canceled run still cleans up, against a context detached from the
// cancellation and bounded by [cleanupGrace]. Running teardown on the canceled
// context instead would make every statement fail instantly, which reports as a
// cleanup that ran and failed rather than as one that never had a chance. Such a
// run returns an error and no report, so a step that fails becomes a warning.
//
// The cancellation usually takes the session of the case with it, because a
// driver closes the connection under a statement it gives up on. The SQL steps then
// do not run. On another session they would act without the search path, the role,
// the database and the temporary tables the case had set, and DROP TABLE orders
// would reach a table the case never made. A case that was canceled in front of its
// first SQL step has set none of them either. A warning names the steps instead.
func (r *runner) runCaseCleanup(ctx context.Context, c Case, result *CaseResult) {
	for index, step := range slices.Backward(c.Cleanup) {
		// The cancellation can also arrive between two cleanup steps.
		if ctx.Err() != nil {
			// A case opens its session for the first SQL step.
			r.unopened = r.unopened || r.operator == nil && slices.ContainsFunc(c.Steps, Step.onCaseSession)
			r.cleanUpCanceled(ctx, c.Cleanup[:index+1], result)
			return
		}
		if failure := r.cleanUp(ctx, index, step, result); failure != "" && ctx.Err() != nil {
			r.warnings = append(r.warnings, failure)
		}
	}
}

// cleanUpCanceled runs the cleanup steps that are left when the run is canceled.
func (r *runner) cleanUpCanceled(ctx context.Context, steps []Step, result *CaseResult) {
	detached, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupGrace)
	defer cancel()
	var notRun []string
	for index, step := range slices.Backward(steps) {
		if step.onCaseSession() && r.loseSession(detached) {
			notRun = append(notRun, cleanupLabel(index, step))
			continue
		}
		if failure := r.cleanUp(detached, index, step, result); failure != "" {
			r.warnings = append(r.warnings, failure)
		}
	}
	if len(notRun) > 0 {
		result.Passed, result.CleanupFailed = false, true
		cause := "the cancellation ended the session of the case"
		if r.operator == nil {
			cause = "the run was canceled before the case had a session"
		}
		r.warnings = append(r.warnings, strings.Join(notRun, ", ")+" did not run: "+cause+", "+
			"and another session has neither its search path, role and database nor its temporary tables")
	}
}

// cleanUp runs one cleanup step, and returns what went wrong.
func (r *runner) cleanUp(ctx context.Context, index int, step Step, result *CaseResult) (failure string) {
	passed, detail := r.execStep(ctx, step)
	result.Steps = append(result.Steps, StepResult{Name: step.Name, Passed: passed, Detail: detail, Kind: StepKindCleanup})
	if passed {
		return ""
	}
	result.Passed, result.CleanupFailed = false, true
	return cleanupLabel(index, step) + " failed: " + detail
}

// cleanupLabel names a cleanup step by its place in the file.
func cleanupLabel(index int, step Step) string {
	label := "cleanup step " + strconv.Itoa(index+1)
	if step.Name != "" {
		label += " " + strconv.Quote(step.Name)
	}
	return label
}

// loseSession reports whether the session of the case is gone, and keeps the case
// from opening another one if it is. A session that could not be opened counts: a
// step that would have set it up did not run. A case without an SQL step so far has
// no session to lose.
func (r *runner) loseSession(ctx context.Context) bool {
	if session, pooled := r.operator.(*sql.Conn); pooled {
		r.sessionLost = r.sessionLost || session.PingContext(ctx) != nil
	}
	r.sessionLost = r.sessionLost || r.operator == nil && r.unopened
	return r.sessionLost
}

func (r *runner) execStep(ctx context.Context, step Step) (passed bool, detail string) {
	kind, _ := step.kind()
	switch kind {
	case stepKindMigrateTo, stepKindApplySchema, stepKindSeed, stepKindDataset, stepKindEstablishSchema, stepKindApplyPlan:
		if err := r.checkPoolStep(kind); err != nil {
			return false, err.Error()
		}
	}
	switch kind {
	case stepKindMigrateTo:
		return r.migrateTo(ctx, step.MigrateTo)
	case stepKindApplySchema:
		return r.applySchema(ctx)
	case stepKindExec, stepKindAssert:
		return r.runSQLStep(ctx, step)
	case stepKindSeed:
		return r.runSeed(ctx, step.Seed)
	case stepKindDataset:
		return r.runDataset(ctx, step.Dataset)
	case stepKindScript:
		return r.runScript(ctx, step.Script)
	case stepKindExternal:
		return r.runExternal(ctx, step.External)
	case stepKindEstablishSchema:
		return r.runEstablishSchema(ctx, step.EstablishSchema)
	case stepKindApplyPlan:
		return r.runApplyPlan(ctx, step.ApplyPlan)
	case stepKindLog:
		// Reaches no database and has no way to fail, so it never decides
		// whether a case passed. It is executed rather than skipped so its
		// position among the steps is what the report shows.
		return true, step.Log
	default:
		return false, "step performs no action"
	}
}

// A pool operation can wait forever on a lock held by this case's SQL
// session. Require the case to end that transaction itself first.
func (r *runner) checkPoolStep(kind stepKind) error {
	if r.operator == nil || r.sessionLost || r.conn.SingleSession() || (kind == stepKindMigrateTo && r.migrationSession != nil) {
		return nil
	}
	if r.conn.PoolLimit() == 1 {
		return errors.New("this step needs another database connection while the case holds its SQL session")
	}
	service, _ := builtinconnectors.Registry().Lookup(r.conn.Info().Dialect)
	if inspector, ok := service.(interface {
		OperatorTransactionOpen(connector.OperatorSession) (bool, error)
	}); ok {
		open, err := inspector.OperatorTransactionOpen(r.operator)
		if err != nil {
			return fmt.Errorf("check the case transaction: %w", err)
		}
		if open {
			return errors.New("commit or roll back the open transaction before a step that uses the database pool")
		}
	}
	return nil
}

func (r *runner) runApplySchema(ctx context.Context) (passed bool, detail string) {
	if r.desiredSchema == nil {
		return false, "apply_schema requires a desired schema root directory"
	}
	applied, notPlanned, err := applyDesiredSchema(ctx, r.conn, r.desiredSchema, r.runtime, r.shape)
	if err != nil {
		return false, fmt.Sprintf("apply_schema failed: %v", err)
	}
	detail = "desired schema applied"
	if !applied {
		detail = "desired schema already applied"
	}
	for _, reason := range notPlanned {
		detail += "; not planned: " + reason
	}
	return true, detail
}

func (r *runner) runMigrateTo(ctx context.Context, target string) (passed bool, detail string) {
	if r.migrationsDir == "" {
		return false, "migrate_to requires a migrations directory"
	}
	m, err := r.newMigrator()
	if err != nil {
		return false, fmt.Sprintf("build migrator: %v", err)
	}
	r.revisionTables = slices.DeleteFunc(
		[]string{m.MigrationsTableIdentifier(), m.MigrationLogTableIdentifier()},
		func(table string) bool { return table == "" },
	)

	normalized := strings.ToLower(strings.TrimSpace(target))
	switch normalized {
	case "latest":
		if err := m.MigrateUp(ctx); err != nil {
			return false, fmt.Sprintf("migrate to latest failed: %v", err)
		}
		return true, "migrated to latest"
	case "0":
		if err := m.MigrateDownTo(ctx, 0); err != nil {
			return false, fmt.Sprintf("migrate to 0 failed: %v", err)
		}
		return true, "migrated to 0"
	default:
		version, err := strconv.ParseInt(normalized, 10, 64)
		if err != nil || version < 0 {
			return false, fmt.Sprintf(
				"invalid migrate_to target %q: expected a non-negative integer, \"latest\", or \"0\"",
				target,
			)
		}
		if err := m.MigrateTo(ctx, version); err != nil {
			return false, fmt.Sprintf("migrate to %d failed: %v", version, err)
		}
		return true, fmt.Sprintf("migrated to %d", version)
	}
}

func (r *runner) newMigrator() (*migrator.Migrator, error) {
	fsys := r.migrationsFS
	if fsys == nil {
		fsys = os.DirFS(r.migrationsDir)
	}
	provider, err := migrator.NewFSMigrationProvider(fsys,
		migrator.WithAtlasTemplateData(migrationfile.AtlasTemplateData{Env: r.atlasEnv}),
		migrator.WithMigrationDirFormat(r.dirFormat), migrator.WithMigrationFormats(migrator.MigrationFormatsOf(r.conn)...),
	)
	if err != nil {
		return nil, err
	}
	conn := r.conn
	if r.migrationSession != nil {
		conn = r.migrationSession
	}
	m := migrator.NewMigrator(conn, provider).WithLogger(slog.New(slog.DiscardHandler))
	if r.revisionsSchema != "" {
		// The table name stays the revision format's own default; only the
		// schema moves, which is the single axis Atlas's --revisions-schema
		// names.
		m = m.WithMigrationsTable(r.revisionsSchema, "")
	}
	return m, nil
}

func (r *runner) runExec(ctx context.Context, statement string) (passed bool, detail string) {
	statements, err := r.statements(ctx)
	if err != nil {
		return false, fmt.Sprintf("exec failed: %v", err)
	}
	result, err := statements.ExecContext(ctx, statement)
	if err != nil {
		return false, fmt.Sprintf("exec failed: %v", err)
	}
	r.lastRowsAffected = nil
	if affected, err := result.RowsAffected(); err == nil {
		r.lastRowsAffected = &affected
	}
	return true, "exec ok"
}

func (r *runner) runSeed(ctx context.Context, seed *SeedStep) (passed bool, detail string) {
	dir := seed.Dir
	if strings.TrimSpace(dir) == "" {
		dir = r.seedDir
	}
	// The test database is a throwaway, so AllowProd bypasses the seeder's
	// protected-environment and protected-table guards, which exist to stop
	// accidental seeding of real environments.
	result, err := seeder.Apply(ctx, r.conn, os.DirFS(dir), seeder.Options{
		Env:       seed.Env,
		AllowProd: true,
	})
	if err != nil {
		return false, fmt.Sprintf("seed failed: %v", err)
	}
	r.lastSeed = result
	return true, fmt.Sprintf("seeded %d file(s)", len(result.Applied))
}

// stepOutcomeKind labels an outcome the pass flag describes wrongly.
//
// It reads the step rather than the detail string, because a detail is prose a
// renderer may reword and a reader may not parse. A failed expected-failure is
// deliberately unlabeled: it did not catch anything, and calling it caught
// would put the label on the case where it is least true.
func stepOutcomeKind(step Step, outcome StepResult) StepKind {
	kind, _ := step.kind()
	if kind == stepKindLog {
		return StepKindLog
	}
	if !outcome.Passed || kind != stepKindAssert {
		return ""
	}
	if step.Assert.ExpectAnyError || step.Assert.ErrorMatches != "" || step.Assert.ErrorContains != "" {
		return StepKindCaught
	}
	return ""
}

func (r *runner) runAssert(ctx context.Context, a *Assertion) (passed bool, detail string) {
	switch {
	case a.RowCount != nil:
		return r.assertRowCount(ctx, a.Query, *a.RowCount)
	case a.Scalar != nil:
		return r.assertScalar(ctx, a)
	case a.ResultSet != nil:
		return r.assertResultSet(ctx, a.Query, *a.ResultSet, a.ResultLayout)
	case a.Match != "":
		return r.assertMatch(ctx, a)
	case a.True:
		return r.assertTrue(ctx, a)
	case a.ErrorMatches != "":
		return r.assertErrorMatches(ctx, a.Query, a.ErrorMatches)
	case a.ExpectAnyError:
		return r.assertAnyError(ctx, a.Query)
	default:
		return r.assertErrorContains(ctx, a.Query, a.ErrorContains)
	}
}

func (r *runner) assertRowCount(ctx context.Context, query string, want int) (passed bool, detail string) {
	rows, err := r.query(ctx, query)
	if err != nil {
		return false, fmt.Sprintf("row_count query failed: %v", err)
	}
	defer func() { _ = rows.Close() }()

	got := 0
	for rows.Next() {
		got++
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Sprintf("row_count query failed while reading rows: %v", err)
	}
	if got != want {
		return false, fmt.Sprintf("expected row_count %d, got %d", want, got)
	}
	return true, fmt.Sprintf("row_count %d", got)
}

func (r *runner) assertScalar(ctx context.Context, a *Assertion) (passed bool, detail string) {
	got, err := r.scanFirstValue(ctx, a)
	if err != nil {
		return false, fmt.Sprintf("scalar query failed: %v", err)
	}
	if got != *a.Scalar {
		return false, fmt.Sprintf("expected scalar %q, got %q", *a.Scalar, got)
	}
	return true, fmt.Sprintf("scalar %q", got)
}

func (r *runner) assertErrorContains(ctx context.Context, query, want string) (passed bool, detail string) {
	err := r.runExpectingError(ctx, query)
	if err == nil {
		return false, fmt.Sprintf("expected an error containing %q, but the query succeeded", want)
	}
	if interruptedRatherThanRefused(err) {
		return false, fmt.Sprintf("the run was interrupted rather than the statement refused: %v", err)
	}
	if !strings.Contains(err.Error(), want) {
		return false, fmt.Sprintf("expected error to contain %q, got %q", want, err.Error())
	}
	return true, fmt.Sprintf("error contained %q", want)
}

// assertResultSet compares a whole result against the rendering the layout
// names.
//
// It reads every row rather than the first, so a query returning more than the
// author expected fails rather than passing on its first row -- which is the
// difference between this and Scalar, and the reason both exist.
func (r *runner) assertResultSet(
	ctx context.Context,
	query, want string,
	layout ResultLayout,
) (passed bool, detail string) {
	columns, rows, err := r.scanResultSet(ctx, query)
	if err != nil {
		return false, fmt.Sprintf("result_set query failed: %v", err)
	}
	got := renderResultSet(columns, rows, layout)
	if layout == ResultLayoutTable {
		got, want = comparableTable(got), comparableTable(want)
	}
	if got != want {
		return false, fmt.Sprintf("expected result set %q, got %q", want, got)
	}
	return true, fmt.Sprintf("result set matched (%d row(s))", len(rows))
}

// comparableTable ignores the optional leading header space, the padding
// after the final column and one heredoc newline. Preserve the indentation
// of data rows, the column separators and blank rows.
func comparableTable(table string) string {
	lines := strings.Split(strings.TrimSuffix(strings.ReplaceAll(table, "\r\n", "\n"), "\n"), "\n")
	lines[0] = strings.TrimPrefix(lines[0], " ")
	for i, line := range lines {
		lines[i] = strings.TrimRight(line, " \t")
	}
	return strings.Join(lines, "\n")
}

// scanResultSet reads the whole result, formatting each value the way every
// other comparison in this package formats one.
func (r *runner) scanResultSet(ctx context.Context, query string) ([]string, [][]string, error) {
	queried, err := r.query(ctx, query)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = queried.Close() }()

	columns, err := queried.Columns()
	if err != nil {
		return nil, nil, err
	}
	types, err := queried.ColumnTypes()
	if err != nil {
		return nil, nil, err
	}
	var rows [][]string
	for queried.Next() {
		dests := make([]any, len(columns))
		for i := range dests {
			dests[i] = new(any)
		}
		if err := queried.Scan(dests...); err != nil {
			return nil, nil, err
		}
		row := make([]string, len(columns))
		for i := range dests {
			row[i] = resultCell(*(dests[i].(*any)), types[i].DatabaseTypeName())
		}
		rows = append(rows, row)
	}
	if err := queried.Err(); err != nil {
		return nil, nil, err
	}
	return columns, rows, nil
}

// renderResultSet lays a result out for comparison.
func renderResultSet(columns []string, rows [][]string, layout ResultLayout) string {
	if layout == ResultLayoutTable {
		return renderResultTable(columns, rows)
	}
	var out strings.Builder
	writer := csv.NewWriter(&out)
	// strings.Builder accepts every write.
	_ = writer.WriteAll(rows)
	return strings.TrimSuffix(out.String(), "\n")
}

// renderResultTable lays a result out as a header, a rule, and padded cells.
//
// Every column is as wide as its widest cell including the header, so the rule
// lines up with the separators above and below it and a diff of two results
// stays readable rather than shifting every column when one value grows.
func renderResultTable(columns []string, rows [][]string) string {
	widths := make([]int, len(columns))
	for i, column := range columns {
		widths[i] = len(column)
	}
	for _, row := range rows {
		for i, cell := range row {
			widths[i] = max(widths[i], len(cell))
		}
	}

	var b strings.Builder
	for i, column := range columns {
		if i > 0 {
			b.WriteString("|")
		}
		fmt.Fprintf(&b, " %-*s ", widths[i], column)
	}
	b.WriteString("\n")
	for i := range columns {
		if i > 0 {
			b.WriteString("+")
		}
		b.WriteString(strings.Repeat("-", widths[i]+2))
	}
	for _, row := range rows {
		b.WriteString("\n")
		for i, cell := range row {
			if i > 0 {
				b.WriteString("|")
			}
			fmt.Fprintf(&b, " %-*s ", widths[i], cell)
		}
	}
	return b.String()
}

// assertMatch searches the full rendered result when a layout is selected.
func (r *runner) assertMatch(ctx context.Context, a *Assertion) (passed bool, detail string) {
	query, pattern, layout := a.Query, a.Match, a.ResultLayout
	expression, err := regexp.Compile(pattern)
	if err != nil {
		return false, fmt.Sprintf("match is not a valid regular expression: %v", err)
	}
	var got string
	if layout == "" {
		got, err = r.scanFirstValue(ctx, a)
	} else {
		columns, rows, queryErr := r.scanResultSet(ctx, query)
		if queryErr != nil {
			return false, fmt.Sprintf("match query failed: %v", queryErr)
		}
		got = renderResultSet(columns, rows, layout)
	}
	if err != nil {
		return false, fmt.Sprintf("match query failed: %v", err)
	}
	if !expression.MatchString(got) {
		return false, fmt.Sprintf("expected %q to match %q", got, pattern)
	}
	return true, fmt.Sprintf("matched %q", pattern)
}

// assertTrue requires the query to answer one value the driver reports as true.
//
// A false value is a test failure rather than an invalid case: the author asked
// a question and the database answered no. A query that returns no row at all
// is a different thing — nothing answered — and is reported as such.
func (r *runner) assertTrue(ctx context.Context, a *Assertion) (passed bool, detail string) {
	message := a.Message
	got, err := r.scanFirstValue(ctx, a)
	if err != nil {
		return false, fmt.Sprintf("true query failed: %v", err)
	}
	if isTruthyValue(got) {
		return true, "true"
	}
	if message == "" {
		return false, fmt.Sprintf("expected a true value, got %q", got)
	}
	return false, fmt.Sprintf("expected a true value, got %q: %s", got, message)
}

// assertErrorMatches is assertErrorContains with a pattern instead of a
// substring.
func (r *runner) assertErrorMatches(ctx context.Context, query, pattern string) (passed bool, detail string) {
	expression, err := regexp.Compile(pattern)
	if err != nil {
		return false, fmt.Sprintf("error_matches is not a valid regular expression: %v", err)
	}
	runErr := r.runExpectingError(ctx, query)
	if runErr == nil {
		return false, fmt.Sprintf("expected an error matching %q, but the query succeeded", pattern)
	}
	if interruptedRatherThanRefused(runErr) {
		return false, fmt.Sprintf("the run was interrupted rather than the statement refused: %v", runErr)
	}
	if !expression.MatchString(runErr.Error()) {
		return false, fmt.Sprintf("expected error %q to match %q", runErr.Error(), pattern)
	}
	return true, fmt.Sprintf("error matched %q", pattern)
}

// assertAnyError requires the query to fail without constraining the message.
//
// It is the weakest expectation of the three, and it is deliberately still an
// expectation: a statement that succeeds fails the case, because the author
// said it should not.
func (r *runner) assertAnyError(ctx context.Context, query string) (passed bool, detail string) {
	err := r.runExpectingError(ctx, query)
	if err == nil {
		return false, "expected an error, but the query succeeded"
	}
	if interruptedRatherThanRefused(err) {
		return false, fmt.Sprintf("the run was interrupted rather than the statement refused: %v", err)
	}
	return true, fmt.Sprintf("error occurred: %v", err)
}

// scanFirstValue runs query and returns its first column of its first row,
// formatted the way every value comparison in this package formats one.
func (r *runner) scanFirstValue(ctx context.Context, a *Assertion) (string, error) {
	rows, err := r.query(ctx, a.Query)
	if err != nil {
		return "", err
	}
	defer func() { _ = rows.Close() }()

	columns, err := rows.Columns()
	if err != nil {
		return "", err
	}
	if len(columns) == 0 {
		return "", fmt.Errorf("query returned no columns")
	}
	if a.True && len(columns) != 1 {
		return "", fmt.Errorf("query returned %d columns, expected one", len(columns))
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", err
		}
		return "", fmt.Errorf("query returned no rows")
	}
	dests := make([]any, len(columns))
	for i := range dests {
		dests[i] = new(any)
	}
	if err := rows.Scan(dests...); err != nil {
		return "", err
	}
	if a.True && rows.Next() {
		return "", fmt.Errorf("query returned more than one row")
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if err := rows.Close(); err != nil {
		return "", err
	}
	return normalizeScalar(*(dests[0].(*any))), nil
}

// isTruthyValue reads a formatted scalar as a boolean.
//
// Engines answer a boolean expression differently -- PostgreSQL prints `true`,
// SQLite and MySQL answer 1 -- so the set is spelled out rather than derived
// from a single driver's behavior.
func isTruthyValue(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "true", "t", "1":
		return true
	default:
		return false
	}
}

// runExpectingError runs query and returns any error it produces, draining the
// result set so errors that only surface during row iteration are observed.
func (r *runner) runExpectingError(ctx context.Context, query string) error {
	rows, err := r.query(ctx, query)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		// Drain the result set so errors that only surface during row iteration
		// are observed.
	}
	return rows.Err()
}

// normalizeScalar renders a scanned value as the string an assertion compares
// against. time.Time is formatted with a fixed layout so date/time columns —
// which some drivers surface as time.Time rather than the stored text — compare
// deterministically instead of via time.Time's default String form (which
// appends " +0000 UTC"). To compare the raw stored text of a date/time column,
// select it as text (for example `CAST(col AS TEXT)`).
func normalizeScalar(v any) string {
	switch val := v.(type) {
	case []byte:
		return string(val)
	case time.Time:
		return val.Format(time.RFC3339Nano)
	default:
		return fmt.Sprintf("%v", v)
	}
}

// runEstablishSchema brings the database to the state a schema source
// describes, which is what a plan case does before applying anything: a plan is
// only meaningful against the state it was computed for.
func (r *runner) runEstablishSchema(
	ctx context.Context,
	step *SchemaSourceStep,
) (passed bool, detail string) {
	if r.resolveSchema == nil {
		return false, "schema steps are only available in a plan test run"
	}
	desired, err := r.resolveSchema(ctx, r.conn, step.URL)
	if err != nil {
		return false, fmt.Sprintf("schema %s failed: %v", step.URL, err)
	}
	// Applied through the same convergence path apply_schema uses, so a plan
	// case starts from a state built exactly the way every other test builds
	// one.
	if _, _, err := applyDesiredSchema(ctx, r.conn, desired, r.runtime, r.shape); err != nil {
		return false, fmt.Sprintf("schema %s failed: %v", step.URL, err)
	}
	return true, ""
}

// runApplyPlan executes a saved plan file, which is the action a plan case
// exists to check.
func (r *runner) runApplyPlan(ctx context.Context, step *ApplyPlanStep) (passed bool, detail string) {
	if r.applyPlan == nil {
		return false, "apply steps are only available in a plan test run"
	}
	if err := r.applyPlan(ctx, r.conn, step.URL); err != nil {
		return false, fmt.Sprintf("apply %s failed: %v", step.URL, err)
	}
	return true, ""
}

// openScratch provisions the database one case runs against.
//
// An empty base URL keeps the historical behavior: shadowdb creates a SQLite
// file in a temporary directory. A base URL names a server, and the case gets a
// database of its own on it, because that is what a caller asking for a
// throwaway target means and what keeps two cases from deciding each other's
// results.
func openScratch(ctx context.Context, baseURL string) (*scratchdb.Scratch, error) {
	if baseURL == "" {
		return nil, nil
	}
	scratch, err := scratchdb.Provision(ctx, baseURL)
	if err != nil {
		return nil, fmt.Errorf("provision a database for this case: %w", err)
	}
	return scratch, nil
}

// interruptedRatherThanRefused reports whether err is the run being stopped
// rather than the statement being refused.
//
// A caught step passes because the DATABASE rejected what it was asked to do.
// A canceled context and an expired deadline are neither: the statement may
// never have reached the server, and counting them as the expected failure
// makes an interrupted suite report that its refusals all occurred. That is the
// one misclassification #2866 names, and it is the one the runtime can identify
// exactly -- a dropped connection surfaces as a driver-specific error with no
// portable sentinel, so it is not claimed here.
func interruptedRatherThanRefused(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// The driver may return the same Go type for DATE and TIMESTAMP. Use the
// column's SQL type to preserve the precision of the value being compared.
func resultCell(value any, dbType string) string {
	stamp, ok := value.(time.Time)
	if !ok {
		return normalizeScalar(value)
	}
	switch strings.ToUpper(dbType) {
	case "DATE":
		return stamp.Format(time.DateOnly)
	case "TIME", "TIME WITHOUT TIME ZONE":
		return stamp.Format("15:04:05.999999999")
	case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE", "DATETIME", "DATETIME2":
		return stamp.Format("2006-01-02 15:04:05.999999999")
	default:
		return normalizeScalar(value)
	}
}

// runSQLStep keeps the statements of one step on the same connection.
// A catch can match a statement failure, never a failure to open the session.
func (r *runner) runSQLStep(ctx context.Context, step Step) (passed bool, detail string) {
	operator, err := r.statements(ctx)
	if err != nil {
		return false, fmt.Sprintf("run the step's SQL: %v", err)
	}
	text := step.Exec
	if step.Assert != nil {
		text = step.Assert.Query
	}
	parts := stepStatements(text, r.conn.Info().Dialect)
	if len(parts) == 0 {
		return false, "the step has no SQL statement"
	}
	if len(parts) > 1 {
		defer func() { r.operator = operator }()
		r.operator = stepSession{OperatorStatements: operator, prefix: parts[:len(parts)-1]}
	}
	last := parts[len(parts)-1]
	if step.Assert == nil {
		return r.runExec(ctx, last)
	}
	assertion := *step.Assert
	assertion.Query = last
	return r.runAssert(ctx, &assertion)
}

// stepStatements splits the SQL of a step, or of one entry of its workload, into
// the statements to send. Their comments stay, because the server reads some of
// them, such as an optimizer hint. A part that holds only comments is left out.
func stepStatements(text, dialect string) []string {
	parts := sqlutil.SplitStatementsWithCommentsForDialect(text, dialect)
	return slices.DeleteFunc(parts, func(part string) bool {
		return strings.TrimSpace(sqlutil.StripCommentsForDialect(part, dialect)) == ""
	})
}

// stepSession reports prefix errors through the same assertion as the
// last statement. Only the last statement supplies rows to the assertion.
type stepSession struct {
	dbschema.OperatorStatements
	prefix []string
}

func (s stepSession) runPrefix(ctx context.Context) error {
	for _, stmt := range s.prefix {
		if _, err := s.OperatorStatements.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}
func (s stepSession) ExecContext(ctx context.Context, stmt string, args ...any) (sql.Result, error) {
	if err := s.runPrefix(ctx); err != nil {
		return nil, err
	}
	return s.OperatorStatements.ExecContext(ctx, stmt, args...)
}
func (s stepSession) QueryContext(ctx context.Context, stmt string, args ...any) (*sql.Rows, error) {
	if err := s.runPrefix(ctx); err != nil {
		return nil, err
	}
	return s.OperatorStatements.QueryContext(ctx, stmt, args...)
}
