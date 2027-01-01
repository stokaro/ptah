// Package migrationlintreport builds and renders migration lint reports.
package migrationlintreport

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"ptah.run/catalog"
	"ptah.run/config/projectconfig"
	"ptah.run/core/coverage"
	"ptah.run/core/hclext"
	"ptah.run/core/lintext"
	"ptah.run/core/renderer"
	"ptah.run/core/schemacomparison"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
	"ptah.run/core/sqlext"
	"ptah.run/core/yamlext"
	"ptah.run/dbschema"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/flagvalue"
	"ptah.run/internal/jsonreport"
	"ptah.run/internal/lintdialect"
	"ptah.run/internal/lintkit"
	"ptah.run/internal/migrationreplay"
	"ptah.run/internal/migrationsnapshot"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/repeatableset"
	"ptah.run/internal/schemalineage"
	"ptah.run/internal/schemaselection"
	"ptah.run/internal/servertarget"
	"ptah.run/internal/urlname"
	"ptah.run/internal/vulnerability"
	"ptah.run/migration/lint"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/migrator"
	"ptah.run/migration/risk"
)

const (
	// FormatText renders a human-readable lint report.
	FormatText = "text"
	// FormatJSON renders a structured JSON lint report.
	FormatJSON = "json"
	// FormatGitHubActions renders GitHub Actions workflow annotations.
	FormatGitHubActions = "github-actions"
	// FormatSARIF renders a SARIF 2.1.0 report.
	FormatSARIF = "sarif"
	// FormatGitLab renders the GitLab Code Quality report, which GitLab CI
	// ingests as a `codequality` artifact and renders on a merge request.
	FormatGitLab = "gitlab"

	// FailOnError fails when any error-severity finding is present.
	FailOnError = "error"
	// FailOnAny fails when any lint finding is present.
	FailOnAny = "any"
	// FailOnNone never fails because of lint findings.
	FailOnNone = "none"
)

// Report is the structured result produced by the migration linter.
type Report struct {
	Failed           bool   `json:"failed"`
	FailureThreshold string `json:"failure_threshold"`
	Dialect          string `json:"dialect,omitempty"`
	// ServerVersion is the server the run planned against, empty when it named
	// none and planned against the dialect default.
	ServerVersion string `json:"server_version,omitempty"`
	// ServerVersionNote says what was planned when ServerVersion selected no
	// measured release line, empty otherwise. A run that planned against
	// something the operator did not name says so here rather than letting the
	// version alone imply an exact match.
	ServerVersionNote string         `json:"server_version_note,omitempty"`
	Dir               string         `json:"dir,omitempty"`
	DisabledRules     []string       `json:"disabled_rules,omitempty"`
	Findings          []lint.Finding `json:"findings"`
	Error             string         `json:"error,omitempty"`
	Versions          []int64        `json:"-"`
	VersionKeys       []string       `json:"-"`
	Analysis          lint.Analysis  `json:"-"`
	// SchemaCurrent and SchemaDesired are the HCL rendering of the dev database
	// before the first analyzed version and after the last one. They are empty
	// unless Options.CaptureSchema asked for them, and empty when the run never
	// reached a dev database. Excluded from the native JSON report, which has
	// its own documented shape.
	SchemaCurrent string `json:"-"`
	SchemaDesired string `json:"-"`
	// AdvisoryOrigin is where the advisory data the extension rules matched
	// came from, zero when the run matched none. A Fallback is the notice
	// [WriteAdvisorySourceNotice] writes.
	AdvisoryOrigin vulnerability.Origin `json:"-"`
}

// Runtime supplies conversion, reporting, and schema rendering for replayed
// schema captures, the statement splitting and rules of each target's owner,
// and the routine body reading the baseline's dependents are resolved with.
type Runtime interface {
	schemaext.ValueContextRuntime
	lintext.Runtime
	// TargetResolver names the engines the runtime serves, through which a
	// dialect of an engine only a provider serves is accepted.
	schemaext.TargetResolver
	schemalineage.Bodies
	goschematodb.Runtime
	schemacomparison.Runtime
	schemaext.ReportingRuntime
	renderer.SchemaService
	yamlext.Runtime
	sqlext.Runtime
	hclext.Runtime
	selectext.Runtime
	coverage.Runtime
}

// AtlasVocabulary is how the compatibility surface reads rule selectors: an
// `atlas.hcl` lint policy and an `atlas:nolint` comment name rules by Atlas
// analyzer and check code, which the lint core does not know. The
// compatibility surface supplies the translation from its Atlas table; a nil
// vocabulary reads every selector as a Ptah rule name or category.
type AtlasVocabulary struct {
	// NoLint translates the selector of an `atlas:nolint` comment into rule
	// names; see [lint.AtlasSelectors].
	NoLint lint.AtlasSelectors
	// Selectors translates a list of selectors, `--disable` entries and
	// `disabled-rules`, into Ptah selectors.
	Selectors func([]string) []string
	// RuleConfigs translates the keys of a per-rule policy into rule names.
	RuleConfigs func(map[string]lint.RuleConfig) map[string]lint.RuleConfig
	// Only, when set, names the rules the run executes: every other rule is
	// disabled before the analysis starts. The strict compatibility policy
	// sets it to the rules the Atlas table maps, so a run reports only what
	// the community binary has a check for.
	Only func(ruleName string) bool
	// Findings, when set, decides each finding of the run; see
	// [lint.Options.FindingPolicy]. The strict compatibility policy sets it,
	// because Only selects whole rules and the community binary decides some
	// checks per statement.
	Findings func(finding lint.Finding, dialect string) []lint.Finding
}

// translate returns the rule policy the lint core reads: the selectors and
// per-rule configs of a compatibility run with their Atlas spellings replaced.
// A nil vocabulary changes nothing.
func (v *AtlasVocabulary) translate(
	compatibility lint.CompatibilityProfile,
	disabled []string,
	rules map[string]lint.RuleConfig,
) ([]string, map[string]lint.RuleConfig) {
	if v == nil || compatibility != lint.CompatibilityProfileAtlas {
		return disabled, rules
	}
	if v.Selectors != nil {
		disabled = v.Selectors(disabled)
	}
	if v.RuleConfigs != nil {
		rules = v.RuleConfigs(rules)
	}
	return disabled, rules
}

// Options are the migration lint inputs shared by native and Atlas-compatible
// commands.
type Options struct {
	// Atlas is the compatibility surface's reading of rule selectors; see
	// [AtlasVocabulary].
	Atlas *AtlasVocabulary
	// Runtime selects the services used to convert and report replayed state.
	Runtime   Runtime
	Dir       string
	FS        fs.FS
	DirFormat string
	Dialect   string
	// ServerVersion pins the server the run plans against. It overrides the
	// `server-version` key of the lint configuration and what a dev database
	// reports about itself.
	ServerVersion string
	ConfigPath    string
	AtlasEnv      string
	DevURL        string
	GitBase       string
	// Published contains paths verified against --base. Nil disables this selector.
	Published  map[string]bool
	GitDir     string
	Disabled   []string
	FailOn     string
	Latest     uint
	Positional []string
	// RevisionVersions maps converted execution-order keys to exact Atlas
	// identities for replay diagnostics. Native callers leave it nil.
	RevisionVersions map[int64]string
	Changed          ChangedOptions
	// Compatibility selects native or command-surface-specific lint semantics.
	Compatibility lint.CompatibilityProfile
	// ChangeCount selects how the analysis counts each file's schema
	// changes; see [lint.Options.ChangeCount]. The zero value counts the
	// changes each statement makes.
	ChangeCount lint.ChangeCount
	// TransactionOwner says who opens the transaction each migration runs in
	// when the tool that applies the directory runs it; see
	// [lint.Options.TransactionOwner]. A caller that reads a directory in a
	// layout of another tool takes it from that layout. The zero value, a
	// migrator that wraps each file, is right for Ptah's and Atlas's layouts.
	TransactionOwner lintext.TransactionOwner
	// AtlasRevisionTable says the run records versions in the Atlas revision
	// table; see [lint.Options.AtlasRevisionTable]. The zero value is Ptah's
	// revision table, which a native run writes unless told otherwise.
	AtlasRevisionTable bool
	// CaptureSchema asks the replay to also read the dev database before the
	// first analyzed version and after the last one, and to report the pair as
	// HCL in [Report.SchemaCurrent] and [Report.SchemaDesired]. Only a caller
	// that renders those values sets it; the two introspections are not paid by
	// a run with no reader for them.
	CaptureSchema bool

	// ObserveChanges judges a statement whose words do not show what it runs,
	// such as a DO block or a CALL, by what it changed in the dev database, as
	// the community Atlas binary does; see [lint.Options.Observed]. Without it
	// the statements a block holds are judged by their text. SQL Server, which
	// that binary does not read, keeps the text either way.
	ObserveChanges bool

	// DevServerDisposable is the operator's declaration that the server
	// DevURL names is the run's own; see
	// [ptah.run/internal/migrationreplay.Options.DevServerDisposable].
	DevServerDisposable bool

	// Advisories supplies the reviewed advisory snapshots that the
	// extensions a migration installs on the dev database are matched
	// against, as [vulnerability.ScanInput.Snapshots] does for a scan. Nil
	// reads the snapshots built into the binary and makes no request. It is
	// asked only on a run whose migrations install an extension and that
	// replays them on a dev database.
	Advisories vulnerability.SnapshotSource
	// RequireAdvisorySource reports an extension as unassessed when
	// Advisories did not get its snapshot from the advisory source, as a scan
	// that names its source counts that as incomplete.
	RequireAdvisorySource bool
}

// ChangedOptions records which CLI values were explicitly provided. This lets
// command packages preserve their flag precedence without making report
// construction depend on Cobra.
type ChangedOptions struct {
	Base          bool
	Dir           bool
	DirFormat     bool
	Dialect       bool
	ServerVersion bool
	AtlasEnv      bool
	DevURL        bool
	GitBase       bool
	GitDir        bool
	Latest        bool
}

type sarifReport struct {
	Version string     `json:"version"`
	Schema  string     `json:"$schema"`
	Runs    []sarifRun `json:"runs"`
}

type sarifInvocation struct {
	ExecutionSuccessful bool                `json:"executionSuccessful"`
	Notifications       []sarifNotification `json:"toolExecutionNotifications"`
}

type sarifNotification struct {
	Level   string       `json:"level"`
	Message sarifMessage `json:"message"`
}

type sarifRun struct {
	Invocations        []sarifInvocation                `json:"invocations,omitempty"`
	Tool               sarifTool                        `json:"tool"`
	OriginalURIBaseIDs map[string]sarifArtifactLocation `json:"originalUriBaseIds,omitempty"`
	Results            []sarifResult                    `json:"results"`
}

type sarifTool struct {
	Driver sarifDriver `json:"driver"`
}

type sarifDriver struct {
	Name           string      `json:"name"`
	InformationURI string      `json:"informationUri,omitempty"`
	Rules          []sarifRule `json:"rules,omitempty"`
}

type sarifRule struct {
	ID               string             `json:"id"`
	Name             string             `json:"name,omitempty"`
	ShortDescription sarifMessage       `json:"shortDescription,omitzero"`
	DefaultConfig    sarifDefaultConfig `json:"defaultConfiguration"`
}

type sarifDefaultConfig struct {
	Level string `json:"level"`
}

type sarifResult struct {
	RuleID              string            `json:"ruleId"`
	RuleIndex           int               `json:"ruleIndex"`
	Level               string            `json:"level"`
	Message             sarifMessage      `json:"message"`
	Locations           []sarifLocation   `json:"locations,omitempty"`
	PartialFingerprints map[string]string `json:"partialFingerprints,omitempty"`
}

type sarifMessage struct {
	Text string `json:"text"`
}

type sarifLocation struct {
	PhysicalLocation sarifPhysicalLocation `json:"physicalLocation"`
}

type sarifPhysicalLocation struct {
	ArtifactLocation sarifArtifactLocation `json:"artifactLocation"`
	Region           *sarifRegion          `json:"region,omitempty"`
}

type sarifArtifactLocation struct {
	URI       string `json:"uri"`
	URIBaseID string `json:"uriBaseId,omitempty"`
}

type sarifRegion struct {
	StartLine int `json:"startLine"`
}

// unmappedRules lists the registered rules a vocabulary with an Only filter
// leaves out, for a compatibility run. It is empty for every other run.
func (v *AtlasVocabulary) unmappedRules(compatibility lint.CompatibilityProfile, runtime lintext.Runtime) ([]string, error) {
	if v == nil || v.Only == nil || compatibility != lint.CompatibilityProfileAtlas {
		return nil, nil
	}
	rules, err := lint.Rules(runtime)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, rule := range rules {
		if !v.Only(rule.Name) && !slices.Contains(names, rule.Name) {
			names = append(names, rule.Name)
		}
	}
	return names, nil
}

// Build returns the migration lint report without rendering it.
func Build(ctx context.Context, opts Options, projectCfg projectconfig.Config) (Report, error) {
	if option := projectCfg.Lint.UnsupportedAnalyzerOption; option != "" {
		return Report{}, unsupportedOption(option)
	}
	if err := schemaext.RequireRuntime(ctx, opts.Runtime); err != nil {
		return Report{}, err
	}
	prepared, err := prepareSourceOptions(ctx, opts, projectCfg)
	if err != nil {
		return Report{}, err
	}
	opts = prepared.options
	sourceFS := opts.FS
	if sourceFS == nil {
		sourceFS = os.DirFS(opts.Dir)
	}
	snapshot, err := migrationsnapshot.Capture(sourceFS)
	if err != nil {
		return Report{}, err
	}
	selection, err := lintVersions(ctx, opts, projectCfg, snapshot)
	if err != nil {
		return Report{}, err
	}
	cfg, err := loadEffectiveConfig(opts, projectCfg, snapshot)
	if err != nil {
		return Report{}, err
	}
	dialect, err := effectiveDialect(opts, cfg.Dialect, prepared.devDialect, opts.devURLSource(projectCfg))
	if err != nil {
		return Report{}, err
	}
	if cfg.RequiresOnline() && dialect != "" {
		if err := lint.ValidateOnlineDialect(dialect); err != nil {
			return Report{}, fmt.Errorf("online: %w", err)
		}
	}
	declared, err := declaredTarget(opts, cfg, dialect)
	if err != nil {
		return Report{}, err
	}
	disabled := append(append(make([]string, 0), cfg.DisabledRules...), opts.Disabled...)
	disabled, ruleConfigs := opts.Atlas.translate(opts.Compatibility, disabled, cfg.Rules)
	unmapped, err := opts.Atlas.unmappedRules(opts.Compatibility, opts.Runtime)
	if err != nil {
		return Report{}, err
	}
	disabled = append(disabled, unmapped...)
	var atlasNoLint lint.AtlasSelectors
	var findingPolicy func(lint.Finding, string) []lint.Finding
	if opts.Atlas != nil {
		atlasNoLint = opts.Atlas.NoLint
		if opts.Compatibility == lint.CompatibilityProfileAtlas {
			findingPolicy = opts.Atlas.Findings
			if opts.Atlas.Only != nil {
				ctx = lintkit.WithStrictAtlas(ctx)
			}
		}
	}
	run := cfg.OptionsForTarget(declared.resolved)
	run.Compatibility = opts.Compatibility
	run.Dialect = dialect
	run.Disabled = disabled
	run.RuleConfigs = ruleConfigs
	run.PathPrefix = filepath.ToSlash(opts.Dir)
	run.Unparsed = unparsedScope(opts)
	// Scoped on the Atlas-compatible surface ONLY, where the pinned
	// community binary is the contract and it reviews just what the dev URL
	// covers.
	//
	// The native surface keeps reviewing everything, deliberately. The
	// argument for scoping — "an object outside the dev URL's reach is never
	// in the before-state the run compares against" — describes a diff-based
	// analyzer. Ptah's is a SQL-text analyzer, which is why it reports
	// TRUNCATE and DROP SCHEMA, neither of which produces a diff. Applying
	// the boundary there turned `DROP TABLE app."Users", app.audit_log;`
	// from two error-grade destructive/drop-table findings and exit 1 into "No lint findings"
	// and exit 0, on a surface with no comparison binary to justify it.
	run.SchemaScope = compatSchemaScope(opts.Compatibility, opts.DevURL)
	run.Selection = lint.VersionSelection{
		Versions:    selection.versions,
		VersionKeys: selection.versionKeys,
		Repeatables: selection.repeatables,
		History:     selection.history,
		Restricted:  selection.restricted,
	}
	run.DirFormat = prepared.dirFormat
	run.AtlasTemplateData = migrationfile.AtlasTemplateData{Env: opts.AtlasEnv}
	run.AtlasSelectors = atlasNoLint
	run.FindingPolicy = findingPolicy
	run.TransactionOwner = opts.TransactionOwner
	run.ChangeCount = opts.ChangeCount
	run.AtlasRevisionTable = opts.AtlasRevisionTable
	outcome, err := lintDirectory(ctx, opts, snapshot, prepared.dirFormat, declared.deferred, run)
	analysis, schemas := outcome.analysis, outcome.schemas
	findings := analysis.Findings()
	reported := analysis.Target()
	report := Report{
		Failed:            shouldFail(findings, opts.FailOn),
		FailureThreshold:  opts.FailOn,
		Dialect:           outcome.dialect,
		ServerVersion:     reported.Version,
		ServerVersionNote: reported.Note,
		Dir:               opts.Dir,
		DisabledRules:     disabled,
		Findings:          findings,
		Versions:          selection.versions,
		VersionKeys:       selection.versionKeys,
		Analysis:          analysis,
		SchemaCurrent:     schemas.current,
		SchemaDesired:     schemas.desired,
		AdvisoryOrigin:    outcome.advisories,
	}
	if err != nil {
		report.Error = err.Error()
		return report, err
	}
	return report, nil
}

func unsupportedOption(option string) error {
	return fmt.Errorf("unsupported atlas.hcl lint option %q. Remove this option before linting", option)
}

// unparsedScope says which statements of this run no server reads.
//
// A dev database replays the up files, and a statement the server refuses ends the
// run, so the parser's opinion of one it accepted adds nothing. It never runs a down
// file. The compatibility report leaves down files out, so with a dev database that
// surface shows none of this, which is the pinned community binary's answer too.
func unparsedScope(opts Options) lint.UnparsedScope {
	if opts.DevURL == "" {
		return lint.UnparsedAll
	}
	return lint.UnparsedDown
}

type preparedSourceOptions struct {
	options    Options
	dirFormat  migrationfile.DirFormat
	devDialect string
}

// PrepareSourceOptions resolves project-backed values and validates every
// option whose error precedes migration source capture in Build. ctx carries
// the run's provider selection, which names the engine of a dev URL only a
// provider serves.
func PrepareSourceOptions(ctx context.Context, opts Options, projectCfg projectconfig.Config) (Options, error) {
	prepared, err := prepareSourceOptions(ctx, opts, projectCfg)
	if err != nil {
		return Options{}, err
	}
	return prepared.options, nil
}

func prepareSourceOptions(
	ctx context.Context,
	opts Options,
	projectCfg projectconfig.Config,
) (preparedSourceOptions, error) {
	opts, err := normalizeOptions(opts, projectCfg)
	if err != nil {
		return preparedSourceOptions{}, err
	}
	dirFormat, err := migrationfile.ParseDirFormat(opts.DirFormat)
	if err != nil {
		return preparedSourceOptions{}, err
	}
	// The engine, not only a built-in dialect: a dev URL of an engine only a
	// provider serves names the provider's target, and is replayed on through
	// that provider.
	devDialect, err := providerurl.Dialect(ctx, opts.DevURL)
	if err != nil {
		return preparedSourceOptions{}, err
	}
	return preparedSourceOptions{
		options:    opts,
		dirFormat:  dirFormat,
		devDialect: devDialect,
	}, nil
}

func normalizeOptions(opts Options, projectCfg projectconfig.Config) (Options, error) {
	if opts.FailOn == "" {
		opts.FailOn = FailOnError
	}
	failOn, err := ParseFailOn(opts.FailOn)
	if err != nil {
		return Options{}, err
	}
	opts.FailOn = failOn
	dialect, err := canonicalDialect(opts.Dialect, opts.Runtime)
	if err != nil {
		return Options{}, err
	}
	opts.Dialect = dialect
	if len(opts.Positional) > 0 {
		msg := fmt.Sprintf("unexpected positional arguments %q: pass the migrations directory via --migrations-dir", opts.Positional)
		return Options{}, errors.New(msg)
	}
	opts.Dir = opts.effectiveDir(projectCfg)
	opts.DirFormat = opts.effectiveDirFormat(projectCfg)
	opts.AtlasEnv = opts.effectiveAtlasEnv(projectCfg)
	opts.DevURL = opts.effectiveDevURL(projectCfg)
	if opts.FS == nil {
		if err := validateDir(opts.Dir); err != nil {
			return Options{}, err
		}
	}
	return opts, nil
}

func (opts Options) effectiveDir(projectCfg projectconfig.Config) string {
	return effectiveProjectString(
		projectconfig.Value[string]{Value: opts.Dir, Present: opts.Changed.Dir},
		projectCfg.StringValue(projectconfig.StringMigrationDir),
	)
}

func (opts Options) effectiveDirFormat(projectCfg projectconfig.Config) string {
	return effectiveProjectString(
		projectconfig.Value[string]{Value: opts.DirFormat, Present: opts.Changed.DirFormat},
		projectCfg.StringValue(projectconfig.StringMigrationFormat),
	)
}

func (opts Options) effectiveAtlasEnv(projectCfg projectconfig.Config) string {
	return effectiveProjectString(
		projectconfig.Value[string]{Value: opts.AtlasEnv, Present: opts.Changed.AtlasEnv},
		projectCfg.StringValue(projectconfig.StringEnvName),
	)
}

// devURLSource names the dev URL [Options.effectiveDevURL] takes, for an
// error: the dev database the project file names where it takes that one, and
// --dev-url otherwise.
func (opts Options) devURLSource(projectCfg projectconfig.Config) urlname.Source {
	if !opts.Changed.DevURL && projectCfg.StringValue(projectconfig.StringDevURL).Present {
		return urlname.ProjectDev()
	}
	return urlname.Flag("--dev-url")
}

func (opts Options) effectiveDevURL(projectCfg projectconfig.Config) string {
	return effectiveProjectString(
		projectconfig.Value[string]{Value: opts.DevURL, Present: opts.Changed.DevURL},
		projectCfg.StringValue(projectconfig.StringDevURL),
	)
}

func effectiveProjectString(
	optionValue,
	configValue projectconfig.Value[string],
) string {
	if optionValue.Present || !configValue.Present {
		return optionValue.Value
	}
	return configValue.Value
}

func loadEffectiveConfig(
	opts Options,
	projectCfg projectconfig.Config,
	fsys fs.FS,
) (*lint.Config, error) {
	cfg, err := loadConfig(opts, fsys)
	if err != nil {
		return nil, err
	}
	if cfg.Dialect == "" {
		cfg.Dialect = projectCfg.Lint.Dialect
	}
	cfg.DisabledRules = slices.Concat(projectCfg.Lint.DisabledRules, cfg.DisabledRules)
	cfg.Rules = effectiveLintRuleConfigs(projectCfg.Lint.RuleConfigs, cfg.Rules)
	if cfg.Naming == nil {
		cfg.Naming = lintNamingFromProject(projectCfg.Lint.Naming)
	}
	// The policy file was canonicalized when it parsed, but a dialect taken
	// from ptah.yaml above never passed through that reader, so it is resolved
	// here. Both spellings reach the same exact-comparison engine.
	canonical, ok := lintdialect.CanonicalIn(cfg.Dialect, opts.Runtime)
	if !ok {
		msg := fmt.Sprintf("invalid dialect %q in lint config: expected %s", cfg.Dialect, lintdialect.Expected)
		return nil, errors.New(msg)
	}
	cfg.Dialect = canonical
	return cfg, nil
}

func effectiveDialect(opts Options, configDialect, devDialect string, dev urlname.Source) (string, error) {
	dialect := configDialect
	if opts.Changed.Dialect {
		dialect = opts.Dialect
	}
	if err := validateDevURLDialect(dialect, devDialect, dev, opts.Runtime); err != nil {
		return "", err
	}
	if dialect == "" {
		dialect = devDialect
	}
	return dialect, nil
}

// lintDirectory analyzes the captured migration directory and replays it on the
// dev database.
//
// The replay does double duty. It has always validated that the SQL runs, and it
// now also reads the schema state the versions the analysis asked about start
// from, because some diagnostics cannot be reached from SQL text alone -- see
// [lintext.BaselineColumn]. When it read any version's state, one that held
// nothing included, the analysis runs a second time with those facts in hand.
//
// The analysis stays first so error precedence does not move: a directory that
// fails to analyze reports that, not a replay error it would also have hit. The
// second pass is skipped whenever the first one asked for nothing, which is
// every run with no renames to resolve and every run without a dev database.
func lintDirectory(
	ctx context.Context,
	opts Options,
	fsys fs.FS,
	dirFormat migrationfile.DirFormat,
	deferred deferredTarget,
	lintOptions lint.Options,
) (lintOutcome, error) {
	dialect := lintOptions.Dialect
	observed := newChangeObserver(opts, dialect)
	lintOptions.Observed = observed.observed()
	enableObjectCapture(opts.DevURL, &lintOptions)
	analysis, err := lint.AnalyzeFS(ctx, opts.Runtime, fsys, lintOptions)
	if err != nil {
		return lintOutcome{dialect: dialect}, err
	}
	// A run refuses a directory holding a file the analysis marked, before it
	// replays anything, and so would the replay. The finding the analysis
	// reports names the file and what to do about it, which the replay's error
	// would not, so the replay is left out.
	if refusesRun(analysis) {
		return lintOutcome{analysis: analysis, dialect: dialect}, nil
	}
	baseline := newBaselineCollector(analysis, opts.DevURL, opts.Runtime)
	capture := newReplaySchemaCapture(opts, analysis)
	objects := newObjectCapture(analysis, opts.DevURL, lintOptions.DatabaseChanges)
	extensions := newExtensionCollector(analysis.ExtensionRequests(), analysis.ExtensionVersions())
	server := newServerTargetCollector(lintOptions.Target, deferred, lintOptions.RequireOnline)
	observed.reads(analysis, func() string { return cmp.Or(deferred.dialectFrom(server), dialect) })
	if err := migrationreplay.Replay(ctx, migrationreplay.Options{
		Dir:                 opts.Dir,
		DirFormat:           dirFormat,
		DevURL:              opts.DevURL,
		DevServerDisposable: opts.DevServerDisposable,
		FS:                  analysis.SnapshotFS(),
		AtlasTemplateData:   migrationfile.AtlasTemplateData{Env: opts.AtlasEnv},
		RevisionVersions:    opts.RevisionVersions,
		ObserveVersion:      versionObservers(objects.versionObserver(), observed.versionObserver(), replayVersionObserver(baseline, capture), extensions.versionObserver()),
		BeforeStatement:     observed.statementObserver(),
		ObserveReplayed:     replayedObservers(objects.replayedObserver(ctx), observed.replayedObserver(ctx), capture.replayedObserver(ctx), extensions.observer(ctx)),
		ObserveServer:       server.observe,
		// The replay runs each file the way the rules judge it.
		OwnTransactions: lintOptions.TransactionOwner == lintext.TransactionOwnerFile,
	}); err != nil {
		// A version the connection refused is reported as itself: the replay
		// error that follows it is downstream of an input that was already
		// wrong.
		if server.err != nil {
			return lintOutcome{analysis: analysis, schemas: capture.result(), dialect: dialect}, server.err
		}
		learned, learnedServer := server.learned()
		learnedDialect := deferred.dialectFrom(server)
		if learnedServer || learnedDialect != "" {
			analysis = analysisWithLearnedTarget(ctx, opts.Runtime, fsys, lintOptions, analysis, learned, learnedDialect)
		}
		if learnedDialect != "" {
			dialect = learnedDialect
		}
		return lintOutcome{analysis: analysis, schemas: capture.result(), dialect: dialect}, fmt.Errorf(
			"error validating migration SQL on dev database: %w", err)
	}
	if server.err != nil {
		return lintOutcome{analysis: analysis, schemas: capture.result(), dialect: dialect}, server.err
	}
	if err := objects.complete(); err != nil {
		return lintOutcome{}, err
	}
	schemas := capture.result()
	learned, learnedServer := server.learned()
	learnedDialect := deferred.dialectFrom(server)
	assessed, origin, err := extensions.assess(ctx, opts)
	if err != nil {
		return lintOutcome{analysis, schemas, dialect, origin}, fmt.Errorf("match the extensions the migrations install against advisory data: %w", err)
	}
	lintOptions.Observed = observed.observed()
	if objects == nil && len(baseline.read) == 0 && !learnedServer && learnedDialect == "" && assessed == nil && len(lintOptions.Observed) == 0 {
		return lintOutcome{analysis, schemas, dialect, origin}, nil
	}
	lintOptions.Extensions = assessed
	if learnedDialect != "" {
		// The rules a run applies follow the product that answered, not the
		// scheme that addressed it: `mysql://` reaching MariaDB ran MySQL's
		// rules, so destructive/drop-system-versioning -- DROP SYSTEM VERSIONING deletes every history row
		// -- never fired on the only family that has the statement.
		lintOptions.Dialect = learnedDialect
		dialect = learnedDialect
	}
	if learnedServer {
		// The reported analysis is the one that had every fact the run could
		// gather, so a version the dev database reported reaches the rules
		// rather than only the summary line.
		lintOptions.Target = learned
	}
	lintOptions.Baseline = baseline.columns
	lintOptions.BaselineIndexes = baseline.indexes
	lintOptions.BaselineDependents = baseline.dependents
	lintOptions.BaselineHypertables = baseline.hypertables
	lintOptions.BaselineObjects = baseline.objects
	lintOptions.BaselineConstraints = baseline.constraints
	lintOptions.BaselineDefaultSchema = baseline.defaultSchema
	lintOptions.BaselineSearchPath = baseline.searchPath
	lintOptions.BaselineRead = baseline.read
	// The second pass re-reads the same files with the baseline facts in hand;
	// it does not replay, so the schema pair the replay captured is still the
	// one that belongs to this analysis.
	reanalyzed, err := lint.AnalyzeFS(ctx, opts.Runtime, fsys, lintOptions)
	return lintOutcome{reanalyzed, schemas, dialect, origin}, err
}

// refusesRun reports whether a run refuses the directory for a file the
// analysis selected; see [lint.File.RunRefusal].
func refusesRun(analysis lint.Analysis) bool {
	return slices.ContainsFunc(analysis.SelectedFiles(), func(file lint.File) bool { return file.RunRefusal != "" })
}

// lintOutcome is what a lint pass produced, including the dialect it settled
// on: a run that took its dialect from the connection reports that product
// rather than the scheme the operator typed.
type lintOutcome struct {
	analysis lint.Analysis
	schemas  replayedSchemas
	dialect  string
	// advisories is where the advisory data the extension rules read came
	// from, zero when the run read none.
	advisories vulnerability.Origin
}

// analysisWithLearnedTarget re-ranks the findings against what the connection
// established, and is what a partial report carries.
//
// A replay that failed part way still connected, so the run knows more about
// the server than the pass it would otherwise return: the version the dev
// database reported, and the capabilities that resolve to. A report built from
// the earlier pass names no server and ranks by the dialect default, which is
// the same output a run against a server that can do nothing produces.
//
// A re-analysis that fails leaves the earlier pass in place. The replay error
// is what this run reports, and replacing it would hide the input that caused
// both.
func analysisWithLearnedTarget(
	ctx context.Context,
	runtime lint.Runtime,
	fsys fs.FS,
	opts lint.Options,
	analysis lint.Analysis,
	learned lint.Target,
	learnedDialect string,
) lint.Analysis {
	if learned.Named() {
		opts.Target = learned
	}
	if learnedDialect != "" {
		opts.Dialect = learnedDialect
	}
	reanalyzed, err := lint.AnalyzeFS(ctx, runtime, fsys, opts)
	if err != nil {
		return analysis
	}
	return reanalyzed
}

// serverTargetCollector records what the dev database reported about itself,
// and only where the run had not already been told.
//
// A version an operator declared outranks one read off a dev database: a dev
// database is a scratch server, often a different release from the one a
// migration will meet, and silently preferring it would make a declaration
// that says one thing produce a run that planned for another.
type serverTargetCollector struct {
	declared lint.Target
	deferred deferredTarget
	// requireOnline says the policy demands the online mode. The configuration
	// could not check the engine for it -- a run that names no dialect has
	// none to check -- so the check lands here, on the product that answered.
	requireOnline bool
	found         lint.Target
	seen          bool
	// product is the dialect the connection reported, recorded whether or not
	// a version came with it. A URL scheme is not a product -- a `mysql://`
	// connection reaches MariaDB and a `postgres://` one CockroachDB -- and
	// the rules a run applies are chosen by dialect, so a run that took the
	// scheme applied one product's rules to another's server.
	product string
	// err is a declared version the connected product refuses. It aborts the
	// replay, so the dev realm is not cleaned and rebuilt to report an input
	// that was already wrong, and it is kept as well so the caller reports it
	// rather than the replay error wrapped around it.
	err error
}

func newServerTargetCollector(
	declared lint.Target,
	deferred deferredTarget,
	requireOnline bool,
) *serverTargetCollector {
	return &serverTargetCollector{declared: declared, deferred: deferred, requireOnline: requireOnline}
}

func (c *serverTargetCollector) observe(info catalog.ServerInfo) error {
	if c.err != nil {
		return c.err
	}
	if c.product == "" {
		if canonical, ok := lintdialect.Canonical(info.Dialect); ok {
			c.product = canonical
		}
	}
	// A policy that requires the online mode is refused on an engine the mode
	// has no measurement for, and the engine is only known here: the
	// configuration validates the dialect it names itself, and a run that
	// named none has nothing to validate. Without this a `postgres://` dev URL
	// reaching CockroachDB or YugabyteDB would lint as that product,
	// find no ON rule that runs there, and report a clean directory for a
	// guarantee nothing measured.
	if c.requireOnline && c.deferred.dialect {
		if err := lint.ValidateOnlineDialect(c.onlineDialect(info)); err != nil {
			c.err = fmt.Errorf("online: %w", err)
			return c.err
		}
	}
	if c.seen {
		return nil
	}
	// The dialect is the connection's own, not the URL's scheme: a postgres://
	// connection can report cockroachdb, and the capabilities it carries are
	// that product's.
	if c.deferred.version != "" {
		target, err := lint.ResolveTarget(info.Dialect, c.deferred.version)
		if err != nil {
			c.err = err
			return err
		}
		c.found, c.seen = target, true
		return nil
	}
	if c.declared.Named() {
		return nil
	}
	c.found = lint.TargetFromServer(info.Dialect, info.Version, info.Capabilities, info.CapabilityNote)
	c.seen = c.found.Named()
	return nil
}

// learned returns the target read off the dev database, and whether one was
// read at all. A server that reported no version leaves the run planning
// against what it already had.
func (c *serverTargetCollector) learned() (lint.Target, bool) {
	return c.found, c.seen
}

// onlineDialect names the engine the online refusal reports. The canonical
// name where this linter knows the product, and the server's own name where it
// does not, so the message says what answered rather than an empty string.
func (c *serverTargetCollector) onlineDialect(info catalog.ServerInfo) string {
	if c.product != "" {
		return c.product
	}
	return info.Dialect
}

// learnedDialect returns the product the connection reported, empty when it
// reported none this linter has rules for. It is separate from [learned]
// because a server that named no version still named itself, and the rules a
// run applies depend on the second answer rather than the first.
func (c *serverTargetCollector) learnedDialect() string {
	return c.product
}

// replayedSchemas is the before/after HCL pair a run captured, empty when it
// captured none.
type replayedSchemas struct {
	current string
	desired string
}

// newReplaySchemaCapture returns the capture the run asked for, or nil when it
// asked for none. A nil capture installs no hooks, so a run that does not
// render `.Schema` replays exactly as it did before this existed.
func newReplaySchemaCapture(opts Options, analysis lint.Analysis) *schemaCapture {
	if !opts.CaptureSchema {
		return nil
	}
	return newSchemaCapture(analysis, opts.DevURL, opts.Runtime)
}

func (c *schemaCapture) result() replayedSchemas {
	if c == nil {
		return replayedSchemas{}
	}
	return replayedSchemas{current: c.current, desired: c.desired}
}

// replayedObserver closes over the run's context, because the hook the replay
// takes carries none and the read behind it is a database round trip that has
// to be cancelable with the rest of the run. It is the shape
// [ptah.run/internal/atlasschema] uses for the same callback.
func (c *schemaCapture) replayedObserver(ctx context.Context) func(*dbschema.DatabaseConnection) error {
	if c == nil {
		return nil
	}
	return func(conn *dbschema.DatabaseConnection) error {
		return c.observeReplayed(ctx, conn)
	}
}

// replayVersionObserver combines the two per-version readers into the single
// hook the replay takes. Either may be absent, and when both are the replay
// gets nil and pays no introspection at all.
func replayVersionObserver(
	baseline *baselineCollector,
	capture *schemaCapture,
) func(context.Context, *migrator.Migration, *dbschema.DatabaseConnection) error {
	observeBaseline := baseline.observer()
	if capture == nil {
		if observeBaseline == nil {
			return nil
		}
		return func(ctx context.Context, migration *migrator.Migration, conn *dbschema.DatabaseConnection) error {
			if migration == nil {
				return nil
			}
			return observeBaseline(ctx, migration.Version, conn)
		}
	}
	return func(ctx context.Context, migration *migrator.Migration, conn *dbschema.DatabaseConnection) error {
		if observeBaseline != nil {
			if migration == nil {
				return nil
			}
			if err := observeBaseline(ctx, migration.Version, conn); err != nil {
				return err
			}
		}
		return capture.observeMigration(ctx, migration, conn)
	}
}

// baselineCollector reads the dev database once per version the analysis asked
// about, while the replay is standing on that version's starting state.
//
// A nil observer is handed to the replay when nothing was asked for, so a
// directory with no renames pays no introspection at all.
type baselineCollector struct {
	runtime baselineRuntime
	wanted  map[int64]bool
	tables  map[int64]baselineTables
	schemas []string
	columns []lintext.BaselineColumn
	// indexes is what covers those columns, from the same read.
	indexes []lintext.BaselineIndex
	// dependents is what reads each of those columns, resolved from the same
	// read rather than a second round trip.
	dependents []lintext.BaselineDependent
	// hypertables are the TimescaleDB hypertables of the same read.
	hypertables []lintext.BaselineHypertable
	// objects are the types, views, triggers and sequences of the same read,
	// of the kinds each read lists in full.
	objects []lintext.BaselineObject
	// constraints are the named table constraints of the same read.
	constraints []lintext.BaselineConstraint
	// defaultSchema is the schema whose tables the reads write without a
	// schema, and searchPath the schemas the dev server resolves a table
	// written without one in ([lintext.Baseline.SearchPath]).
	defaultSchema string
	searchPath    []string
	// read lists every version whose state was read, a version whose state
	// held nothing among them, with the kinds of object each read lists in
	// full: the first version of a directory starts from the empty dev
	// database, and that is an answer, not a missing read.
	read []lintext.BaselineRead
}

func newBaselineCollector(analysis lint.Analysis, devURL string, runtime baselineRuntime) *baselineCollector {
	versions := analysis.BaselineVersions()
	collector := &baselineCollector{runtime: runtime, wanted: make(map[int64]bool, len(versions))}
	for _, version := range versions {
		collector.wanted[version] = true
	}
	if len(versions) > 0 {
		collector.tables = baselineTablesByVersion(analysis.SelectedFiles())
	}
	if scope := schemaselection.FromURL(devURL).Scope; scope != "" {
		collector.schemas = []string{scope}
	}
	return collector
}

// observer returns the replay hook, or nil when the analysis asked for nothing
// so the replay runs exactly as it did before this existed.
func (c *baselineCollector) observer() func(context.Context, int64, *dbschema.DatabaseConnection) error {
	if len(c.wanted) == 0 {
		return nil
	}
	return c.observe
}

func (c *baselineCollector) observe(
	ctx context.Context,
	version int64,
	conn *dbschema.DatabaseConnection,
) error {
	if c == nil || !c.wanted[version] {
		return nil
	}
	state, err := readBaselineState(ctx, conn, version, c.schemas, c.runtime, c.tables[version])
	if err != nil {
		return err
	}
	c.columns = append(c.columns, state.columns...)
	c.indexes = append(c.indexes, state.indexes...)
	c.dependents = append(c.dependents, state.dependents...)
	c.hypertables = append(c.hypertables, state.hypertables...)
	c.objects = append(c.objects, state.objects...)
	c.constraints = append(c.constraints, state.constraints...)
	c.defaultSchema = conn.Info().Schema
	c.searchPath = slices.Clone(conn.Info().IdentifierSemantics.SearchPath)
	c.read = append(c.read, state.read)
	return nil
}

// validateDevURLDialect refuses a lint dialect that contradicts the dev
// database the directory will be replayed on.
//
// The predicate is lintdialect.Compatible, the same one the apply-time gate in
// internal/migrationlintgate applies to the connected database. Sharing it is
// the point rather than an economy: when these two commands answered the same
// question with two comparisons, `ptah migrations lint` accepted policy files
// that `ptah migrations up` then refused, which is the inconsistency
// stokaro/ptah#270 asked to remove.
func validateDevURLDialect(dialect, devDialect string, dev urlname.Source, served schemaext.TargetResolver) error {
	if lintdialect.CompatibleIn(dialect, devDialect, served) {
		return nil
	}
	return fmt.Errorf("lint dialect %q does not match %s", dialect, dev.Attribute("dialect", devDialect))
}

// loadConfig reads the explicit --lint-config file, or the conventional
// .ptah-lint.yaml inside the linted directory when present.
func loadConfig(opts Options, fsys fs.FS) (*lint.Config, error) {
	if opts.ConfigPath != "" {
		return lint.LoadConfig(opts.Runtime, opts.ConfigPath)
	}
	return lint.LoadConfigFS(opts.Runtime, fsys, lint.ConfigFileName)
}

// lintNamingFromProject spells a project file's naming block the way the
// linter reads it. `error = true` is Atlas's one severity switch, so it
// becomes the block's severity; a nil block stays nil, which leaves the
// naming rules silent.
func lintNamingFromProject(naming *projectconfig.LintNamingConfig) *lint.NamingConfig {
	if naming == nil {
		return nil
	}
	converted := &lint.NamingConfig{
		Match:      naming.Match,
		Message:    naming.Message,
		Schema:     lintNamingPattern(naming.Schema),
		Table:      lintNamingPattern(naming.Table),
		Column:     lintNamingPattern(naming.Column),
		Index:      lintNamingPattern(naming.Index),
		ForeignKey: lintNamingPattern(naming.ForeignKey),
		Check:      lintNamingPattern(naming.Check),
	}
	if naming.Error {
		converted.Severity = lint.SeverityError
	}
	return converted
}

func lintNamingPattern(pattern *projectconfig.LintNamingPattern) *lint.NamingPattern {
	if pattern == nil {
		return nil
	}
	return &lint.NamingPattern{Match: pattern.Match, Message: pattern.Message}
}

func effectiveLintRuleConfigs(
	projectRules map[string]projectconfig.LintRuleConfig,
	configRules map[string]lint.RuleConfig,
) map[string]lint.RuleConfig {
	if len(projectRules) == 0 {
		return cloneLintRuleConfigs(configRules)
	}
	merged := make(map[string]lint.RuleConfig, len(projectRules)+len(configRules))
	for code, rule := range projectRules {
		merged[code] = lint.RuleConfig{
			Severity: lint.Severity(rule.Severity),
			Exclude:  slices.Clone(rule.Exclude),
			// The declaration travels with the entry. Dropping these here is
			// what would make `lint { rule ... }` parse, validate, and then
			// never run -- accepted and ignored, which is the state
			// stokaro/ptah#1706 was filed about.
			Match:         rule.Match,
			Message:       rule.Message,
			Title:         rule.Title,
			Dialects:      slices.Clone(rule.Dialects),
			AppliesToDown: rule.AppliesToDown,
		}
	}
	for code, rule := range configRules {
		rule.Exclude = slices.Clone(rule.Exclude)
		rule.Dialects = slices.Clone(rule.Dialects)
		merged[code] = rule
	}
	return merged
}

func cloneLintRuleConfigs(values map[string]lint.RuleConfig) map[string]lint.RuleConfig {
	if len(values) == 0 {
		return nil
	}
	cloned := make(map[string]lint.RuleConfig, len(values))
	for code, rule := range values {
		rule.Exclude = slices.Clone(rule.Exclude)
		rule.Dialects = slices.Clone(rule.Dialects)
		cloned[code] = rule
	}
	return cloned
}

func lintVersions(
	ctx context.Context,
	opts Options,
	cfg projectconfig.Config,
	fsys fs.FS,
) (lintVersionSelection, error) {
	if opts.Published != nil {
		return opts.unpublishedSelection(fsys)
	}
	atlasLatestZero := atlasExplicitLatestZero(opts)
	projectSelectors := projectLintSelectorUse{
		latest: !opts.Changed.GitBase,
		git:    !opts.Changed.Latest || atlasLatestZero,
	}
	latest, latestSet := effectiveLatest(opts, cfg, projectSelectors)
	git, err := effectiveGit(opts, cfg, projectSelectors)
	if err != nil {
		return lintVersionSelection{}, err
	}
	if !git.ok && gitDirConfigured(opts, cfg, projectSelectors) {
		return lintVersionSelection{}, fmt.Errorf("--git-dir requires --git-base")
	}
	if latestSet && git.ok {
		return lintVersionSelection{}, fmt.Errorf("--latest and --git-base are mutually exclusive")
	}
	if latestSet {
		if latest <= 0 {
			return lintVersionSelection{}, fmt.Errorf("--latest must be greater than zero")
		}
		dirFormat, err := migrationfile.ParseDirFormat(opts.DirFormat)
		if err != nil {
			return lintVersionSelection{}, err
		}
		repeatables, err := selectorRepeatables(fsys, dirFormat, opts.Compatibility)
		if err != nil {
			return lintVersionSelection{}, err
		}
		// A layout converted from another tool keeps its version order, which
		// its file names do not carry.
		nameOrder := len(opts.RevisionVersions) == 0
		selection, err := latestMigrationSelection(fsys, uint(latest), dirFormat, repeatables, nameOrder)
		selection.restricted = true
		return selection, err
	}
	if git.ok {
		dirFormat, err := migrationfile.ParseDirFormat(opts.DirFormat)
		if err != nil {
			return lintVersionSelection{}, err
		}
		repeatables, err := selectorRepeatables(fsys, dirFormat, opts.Compatibility)
		if err != nil {
			return lintVersionSelection{}, err
		}
		selection, err := opts.gitChangedMigrationSelection(ctx, git.base, git.dir, dirFormat, repeatables)
		selection.restricted = true
		return selection, err
	}
	return lintVersionSelection{}, nil
}

// selectorRepeatables is the set of repeatable migrations a file selector
// reads the directory with. It is the set [lint.AnalyzeFS] reads under the
// same profile and format, from the same [repeatableset.Paths], so a selector
// never picks a file by a version the analysis does not give it, and never
// refuses as unversioned a file the migrator runs.
func selectorRepeatables(
	fsys fs.FS,
	dirFormat migrationfile.DirFormat,
	profile lint.CompatibilityProfile,
) (map[string]struct{}, error) {
	if profile == lint.CompatibilityProfileAtlas {
		return nil, nil
	}
	return repeatableset.Paths(fsys, dirFormat)
}

type lintVersionSelection struct {
	history     map[string]lint.HistoryChange
	versions    []int64
	versionKeys []string
	// repeatables are the selected repeatable migrations, by path relative to
	// the migration directory.
	repeatables []string
	restricted  bool
	seenVersion map[int64]struct{}
	seenKey     map[string]struct{}
}

func newLintVersionSelection() lintVersionSelection {
	return lintVersionSelection{
		seenVersion: make(map[int64]struct{}),
		seenKey:     make(map[string]struct{}),
	}
}

func (s *lintVersionSelection) add(file migrationfile.File) {
	key := file.RevisionVersion()
	if key != "" {
		if _, ok := s.seenKey[key]; !ok {
			s.seenKey[key] = struct{}{}
			s.versionKeys = append(s.versionKeys, key)
		}
	}
	if _, ok := s.seenVersion[file.Version]; ok {
		return
	}
	s.seenVersion[file.Version] = struct{}{}
	s.versions = append(s.versions, file.Version)
}

func (s *lintVersionSelection) sort() {
	slices.Sort(s.versions)
	slices.Sort(s.repeatables)
	slices.SortFunc(s.versionKeys, compareRevisionVersionKeys)
}

func compareRevisionVersionKeys(a, b string) int {
	return cmp.Or(cmp.Compare(revisionVersionKeyRank(a), revisionVersionKeyRank(b)), strings.Compare(a, b))
}

func revisionVersionKeyRank(key string) int64 {
	if key == "R" {
		return math.MaxInt64
	}
	numeric, ok := strings.CutSuffix(key, "R")
	if ok {
		version, err := strconv.ParseInt(numeric, 10, 64)
		if err == nil {
			return version
		}
	}
	version, err := strconv.ParseInt(key, 10, 64)
	if err == nil {
		return version
	}
	return math.MaxInt64
}

type projectLintSelectorUse struct {
	latest bool
	git    bool
}

func effectiveLatest(
	opts Options,
	cfg projectconfig.Config,
	projectSelectors projectLintSelectorUse,
) (int, bool) {
	if atlasExplicitLatestZero(opts) {
		// Atlas CE treats an explicit --latest 0 as an absent latest
		// selector. The flag still suppresses project lint.latest, while a Git
		// selector remains eligible to select the changeset.
		return 0, false
	}
	if opts.Changed.Latest {
		return int(opts.Latest), true
	}
	if !projectSelectors.latest {
		return 0, false
	}
	value := cfg.LintLatestValue()
	if value.Present {
		return value.Value, true
	}
	return 0, false
}

func atlasExplicitLatestZero(opts Options) bool {
	return opts.Compatibility == lint.CompatibilityProfileAtlas &&
		opts.Changed.Latest &&
		opts.Latest == 0
}

type effectiveGitOptions struct {
	base string
	dir  string
	ok   bool
}

// effectiveGitBase merges the command-line --git-base with the project value,
// without judging it. Keeping the merge in one place is what stops "a selector
// was named" and "the selector is usable" from becoming two different
// definitions of --git-base.
func effectiveGitBase(
	opts Options,
	cfg projectconfig.Config,
	projectSelectors projectLintSelectorUse,
) string {
	configGitBase := cfg.StringValue(projectconfig.StringLintGitBase)
	if !opts.Changed.GitBase && projectSelectors.git && configGitBase.Present {
		return configGitBase.Value
	}
	return opts.GitBase
}

func effectiveGit(
	opts Options,
	cfg projectconfig.Config,
	projectSelectors projectLintSelectorUse,
) (effectiveGitOptions, error) {
	gitBase := effectiveGitBase(opts, cfg, projectSelectors)
	gitDir := opts.GitDir
	configGitDir := cfg.StringValue(projectconfig.StringLintGitDir)
	if !opts.Changed.GitDir && projectSelectors.git && configGitDir.Present {
		gitDir = configGitDir.Value
	}
	if strings.TrimSpace(gitBase) == "" {
		return effectiveGitOptions{dir: gitDir}, nil
	}
	if err := validateGitBaseRef(gitBase); err != nil {
		return effectiveGitOptions{}, err
	}
	if strings.TrimSpace(gitDir) == "" {
		gitDir = "."
	}
	return effectiveGitOptions{base: gitBase, dir: gitDir, ok: true}, nil
}

func validateGitBaseRef(ref string) error {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return fmt.Errorf("--git-base requires a non-empty ref")
	}
	if strings.HasPrefix(ref, "-") || strings.ContainsAny(ref, "\x00\r\n") {
		return fmt.Errorf("--git-base %q is not a safe Git ref", ref)
	}
	return nil
}

func gitDirConfigured(
	opts Options,
	cfg projectconfig.Config,
	projectSelectors projectLintSelectorUse,
) bool {
	if opts.Changed.GitDir {
		return true
	}
	if !projectSelectors.git {
		return false
	}
	configGitDir := cfg.StringValue(projectconfig.StringLintGitDir)
	return configGitDir.Present && configGitDir.Value != ""
}

func (opts Options) gitChangedMigrationSelection(
	ctx context.Context,
	gitBase, gitDir string,
	dirFormat migrationfile.DirFormat,
	repeatables map[string]struct{},
) (lintVersionSelection, error) {
	repoRoot, err := gitOutput(ctx, gitDir, "rev-parse", "--show-toplevel")
	if err != nil {
		return lintVersionSelection{}, fmt.Errorf("find git repository root: %w", err)
	}
	// Both sides are canonicalized before they are compared, because git and
	// the process answer with different spellings of the same directory and
	// filepath.Rel reconciles none of it.
	//
	// A repository reached through a symlink is the portable case: git reports
	// the real path while filepath.Abs keeps the link, so Rel returns
	// "../../link/migrations" and a directory plainly inside the repository is
	// declared outside it. On Windows the same thing arrives as the 8.3 short
	// name -- the process cwd is C:\Users\RUNNER~1\... while git returns
	// C:/Users/runneradmin/... -- which is what windows-latest reported.
	// ResolveWithinRoot with no root is the house Abs+Clean+EvalSymlinks, and
	// on Windows its EvalSymlinks also expands the short name.
	migrationsAbs, err := pathguard.ResolveWithinRoot(opts.Dir, "")
	if err != nil {
		return lintVersionSelection{}, fmt.Errorf("resolve migrations directory: %w", err)
	}
	repoRootPath, err := pathguard.ResolveWithinRoot(strings.TrimRight(repoRoot, "\r\n"), "")
	if err != nil {
		return lintVersionSelection{}, fmt.Errorf("resolve git repository root: %w", err)
	}
	relDir, err := filepath.Rel(repoRootPath, migrationsAbs)
	if err != nil {
		return lintVersionSelection{}, fmt.Errorf("resolve migrations directory relative to git repository: %w", err)
	}
	if strings.HasPrefix(relDir, ".."+string(filepath.Separator)) || relDir == ".." || filepath.IsAbs(relDir) {
		return lintVersionSelection{}, fmt.Errorf("migrations directory %s is outside git repository %s", migrationsAbs, repoRootPath)
	}
	// Strict compatibility selects changed paths without checking history.
	if opts.Atlas == nil || opts.Atlas.Only == nil {
		return gitHistorySelection(ctx, repoRootPath, gitBase, filepath.ToSlash(relDir), dirFormat, repeatables)
	}
	changed, err := gitOutput(ctx, repoRootPath,
		"diff",
		"--name-only",
		"-z",
		"--diff-filter=ACMR",
		"--end-of-options",
		gitBase+"...HEAD",
		"--",
		filepath.ToSlash(relDir),
	)
	if err != nil {
		return lintVersionSelection{}, fmt.Errorf("detect git changeset against %q: %w", gitBase, err)
	}
	selection, err := migrationSelectionFromChangedPaths(changed, filepath.ToSlash(relDir), dirFormat, repeatables)
	if err != nil {
		return lintVersionSelection{}, err
	}
	return selection, nil
}

// GitCommandError reports a git invocation this package made on behalf of
// --git-base or --git-dir that exited non-zero.
//
// Subcommand, Args, Output and Err are retained separately from the rendered
// message so a compatibility adapter can reproduce an external surface's
// diagnostic without parsing this error's text. Error keeps the full
// invocation, which is what the native surface reports and what makes a failed
// selection reproducible by hand; a caller that needs a terser rendering builds
// it from the fields rather than by trimming the string.
type GitCommandError struct {
	// Subcommand is the git verb, the first element of Args.
	Subcommand string
	// Args is the complete argument vector, without the leading "git".
	Args []string
	// Output is git's combined output, trimmed.
	Output string
	// Err is the process failure, normally an *exec.ExitError.
	Err error
}

func (e *GitCommandError) Error() string {
	return fmt.Sprintf("git %s: %v: %s", strings.Join(e.Args, " "), e.Err, e.Output)
}

func (e *GitCommandError) Unwrap() error { return e.Err }

func gitOutput(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	output, err := cmd.Output()
	if err != nil {
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			output = append(output, exit.Stderr...)
		}
		subcommand := ""
		if len(args) > 0 {
			subcommand = args[0]
		}
		return "", &GitCommandError{
			Subcommand: subcommand,
			Args:       slices.Clone(args),
			Output:     strings.TrimSpace(string(output)),
			Err:        err,
		}
	}
	return string(output), nil
}

// migrationSelectionFromChangedPaths selects the migrations of the changed
// files git names, relative to the repository root, under the migration
// directory relDir. A changed repeatable migration is selected by its path in
// the directory, since it has no version.
func migrationSelectionFromChangedPaths(
	changed, relDir string,
	dirFormat migrationfile.DirFormat,
	repeatables map[string]struct{},
) (lintVersionSelection, error) {
	selection := newLintVersionSelection()
	var unversioned []string
	for name := range strings.SplitSeq(changed, "\x00") {
		if !strings.EqualFold(path.Ext(name), ".sql") {
			continue
		}
		if inDir, ok := pathInDir(name, relDir); ok {
			if _, repeatable := repeatables[inDir]; repeatable {
				selection.repeatables = append(selection.repeatables, inDir)
				continue
			}
		}
		parsed, err := parseChangedMigrationName(path.Base(name), dirFormat)
		if err != nil {
			unversioned = append(unversioned, name)
			continue
		}
		if parsed.Version < 0 {
			continue
		}
		selection.add(*parsed)
	}
	if len(unversioned) > 0 {
		return lintVersionSelection{}, fmt.Errorf("--git-base requires versioned migration files; unversioned SQL files found: %s", strings.Join(unversioned, ", "))
	}
	selection.sort()
	return selection, nil
}

func parseChangedMigrationName(name string, dirFormat migrationfile.DirFormat) (*migrationfile.File, error) {
	switch dirFormat {
	case migrationfile.DirFormatPtah:
		return migrationfile.ParseFileName(name)
	case migrationfile.DirFormatAtlas:
		return migrationfile.ParseAtlasFileName(name)
	}
	if parsed, err := migrationfile.ParseFileName(name); err == nil {
		return parsed, nil
	}
	return migrationfile.ParseAtlasFileNameForAutoDetection(name)
}

// pathInDir is name, a slash-separated path relative to the repository root,
// relative to the directory dir under that root instead, and false when name is
// not inside dir.
func pathInDir(name, dir string) (string, bool) {
	if dir == "." || dir == "" {
		return name, true
	}
	return strings.CutPrefix(name, dir+"/")
}

// latestMigrationSelection selects the latest migration versions. A repeatable
// migration has no version, so it is never among them, and it does not count
// as an unversioned file either: a full run or --git-base lints it.
func latestMigrationSelection(
	fsys fs.FS,
	latest uint,
	dirFormat migrationfile.DirFormat,
	repeatables map[string]struct{},
	nameOrder bool,
) (lintVersionSelection, error) {
	unversioned, err := unversionedSQLFiles(fsys, dirFormat, repeatables)
	if err != nil {
		return lintVersionSelection{}, err
	}
	if len(unversioned) > 0 {
		return lintVersionSelection{}, fmt.Errorf("--latest requires versioned migration files; unversioned SQL files found: %s", strings.Join(unversioned, ", "))
	}
	files, err := migrationfile.Discover(fsys, dirFormat)
	if err != nil {
		return lintVersionSelection{}, err
	}
	selection := latestMigrationSelectionFromFiles(files, latest, nameOrder)
	if len(selection.versionKeys) == 0 && len(files) == 0 {
		// An empty migration directory selects no versions rather than failing.
		// The pinned Atlas community binary exits 0 with no output for
		// `migrate lint --latest 1` on one, which is the shape a repository
		// linting its migrations in CI has before the first migration exists
		// (stokaro/ptah#1241, adjacent to item 7).
		//
		// The refusal is kept when the directory DOES hold migration files that
		// carry no version, because then --latest was asked to select from a
		// set it cannot order, and dropping the diagnostic would silently lint
		// nothing.
		return lintVersionSelection{}, nil
	}
	if len(selection.versionKeys) == 0 {
		return lintVersionSelection{}, fmt.Errorf("no versioned migration files found for --latest")
	}
	return selection, nil
}

// latestMigrationSelectionFromFiles selects the last latest versions of files.
// nameOrder selects the file-name order an Atlas directory runs in; a layout
// converted from another tool runs in version order instead.
func latestMigrationSelectionFromFiles(files []migrationfile.File, latest uint, nameOrder bool) lintVersionSelection {
	candidates := make([]migrationfile.File, 0, len(files))
	maxVersion := maxMigrationFileVersion(files)
	atlasOrder := nameOrder && len(files) > 0
	for _, file := range files {
		atlasOrder = atlasOrder && file.Format == migrationfile.DirFormatAtlas
		if file.Version <= 0 && !file.Repeatable && file.Format != migrationfile.DirFormatAtlas {
			continue
		}
		candidates = append(candidates, file)
	}
	slices.SortStableFunc(candidates, func(a, b migrationfile.File) int {
		// Atlas orders a directory by file name, so the latest file of
		// 9_a.sql and 10_b.sql is 9_a.sql, and v1_x.sql comes after 2_b.sql.
		if atlasOrder {
			return strings.Compare(a.Path, b.Path)
		}
		return cmp.Or(
			cmp.Compare(migrationFileVersionRank(a, maxVersion), migrationFileVersionRank(b, maxVersion)),
			strings.Compare(a.Name, b.Name),
		)
	})

	unique := make([]migrationfile.File, 0, len(candidates))
	seen := make(map[string]struct{})
	for _, file := range candidates {
		key := file.RevisionVersion()
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, file)
	}
	if latest < uint(len(unique)) {
		unique = unique[len(unique)-int(latest):]
	}
	selection := newLintVersionSelection()
	for _, file := range unique {
		selection.add(file)
	}
	selection.sort()
	return selection
}

func maxMigrationFileVersion(files []migrationfile.File) int64 {
	var maxVersion int64
	for _, file := range files {
		if file.Version > maxVersion {
			maxVersion = file.Version
		}
	}
	return maxVersion
}

func migrationFileVersionRank(file migrationfile.File, maxVersion int64) int64 {
	if file.Repeatable && file.Version == 0 {
		return maxVersion + 1
	}
	return file.Version
}

func unversionedSQLFiles(
	fsys fs.FS,
	dirFormat migrationfile.DirFormat,
	repeatables map[string]struct{},
) ([]string, error) {
	var names []string
	hasAtlasSum := false
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if path.Base(p) == "atlas.sum" {
			hasAtlasSum = true
			return nil
		}
		if _, repeatable := repeatables[p]; !repeatable && strings.EqualFold(path.Ext(p), ".sql") {
			names = append(names, p)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to scan migration files for --latest: %w", err)
	}

	var unversioned []string
	parseAtlasName := migrationfile.ParseAtlasFileNameForAutoDetection
	if hasAtlasSum || dirFormat == migrationfile.DirFormatAtlas {
		parseAtlasName = migrationfile.ParseAtlasFileName
	}
	for _, name := range names {
		known, err := knownVersionedMigration(fsys, name, dirFormat, parseAtlasName)
		if err != nil {
			return nil, err
		}
		if !known {
			unversioned = append(unversioned, name)
		}
	}
	slices.Sort(unversioned)
	return unversioned, nil
}

func knownVersionedMigration(
	fsys fs.FS,
	name string,
	dirFormat migrationfile.DirFormat,
	parseAtlasName func(string) (*migrationfile.File, error),
) (bool, error) {
	base := path.Base(name)
	if dirFormat != migrationfile.DirFormatAtlas {
		if _, err := migrationfile.ParseFileName(base); err == nil {
			return true, nil
		}
	}
	if dirFormat == migrationfile.DirFormatPtah {
		return false, nil
	}
	if _, err := parseAtlasName(base); err == nil {
		return true, nil
	}

	raw, err := fs.ReadFile(fsys, name)
	if err != nil {
		return false, fmt.Errorf("failed to read %s: %w", name, err)
	}
	sql := string(raw)
	return migrationfile.LooksAtlasTemplateSQL(sql) && strings.Contains(sql, "define "), nil
}

func shouldFail(findings []lint.Finding, failOn string) bool {
	switch failOn {
	case FailOnNone:
		return false
	case FailOnAny:
		return len(findings) > 0
	default:
		for _, finding := range findings {
			if finding.Severity == lint.SeverityError {
				return true
			}
		}
		return false
	}
}

// jsonHeader names the JSON report and the version of its contract. The report
// `migrations lint --attach` publishes is the same document.
var jsonHeader = jsonreport.Header{ContractVersion: 1, Command: "migrations lint"}

// Write renders a migration lint report using a native Ptah output format.
func Write(w io.Writer, format string, report Report) error {
	switch format {
	case FormatJSON:
		encoder := json.NewEncoder(w)
		encoder.SetIndent("", "  ")
		return encoder.Encode(struct {
			jsonreport.Header
			Report
		}{jsonHeader, report})
	case FormatGitHubActions:
		writeGitHubActions(w, report)
		return nil
	case FormatSARIF:
		return writeSARIF(w, report)
	case FormatGitLab:
		return writeGitLab(w, report)
	default:
		writeText(w, report)
		return nil
	}
}

// gitlabFinding is one entry of the GitLab Code Quality report. The field
// names are GitLab's, not Ptah's, and every one of them is required: GitLab
// drops an entry that is missing a fingerprint or a location rather than
// reporting the omission.
type gitlabFinding struct {
	Description string         `json:"description"`
	CheckName   string         `json:"check_name"`
	Fingerprint string         `json:"fingerprint"`
	Severity    string         `json:"severity"`
	Location    gitlabLocation `json:"location"`
}

type gitlabLocation struct {
	Path  string      `json:"path"`
	Lines gitlabLines `json:"lines"`
}

type gitlabLines struct {
	Begin int `json:"begin"`
}

// gitlabSeverity maps Ptah's three severities onto GitLab's five. GitLab also
// has `critical` and `blocker`; nothing here emits them for a finding, because
// Ptah has no severity that means either, and inventing one would make a rule
// look worse in GitLab than it is in every other renderer.
func gitlabSeverity(severity lint.Severity) string {
	switch severity {
	case lint.SeverityError:
		return "major"
	case lint.SeverityInfo:
		return "info"
	default:
		return "minor"
	}
}

// gitlabBeginLine is the line GitLab anchors an entry to. Ptah reports line 0
// for a file-level finding, and GitLab requires a line, so those anchor to the
// first line of the file they are about.
func gitlabBeginLine(line int) int {
	if line > 0 {
		return line
	}
	return 1
}

// gitlabFingerprint identifies a finding across pipeline runs so GitLab can
// tell a new one from a surviving one. It hashes what the finding says rather
// than where it sits in the report, so reordering the corpus does not present
// every finding as new. The occurrence ordinal distinguishes two findings that
// agree on all four fields, which GitLab would otherwise collapse into one.
func gitlabFingerprint(finding lint.Finding, occurrence int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d\x00%s\x00%d",
		finding.Rule, finding.File, finding.Line, finding.Message, occurrence)))
	return hex.EncodeToString(sum[:])
}

// writeGitLab renders the report as a GitLab Code Quality artifact.
//
// A failed run is reported as an entry rather than as an empty array. The
// array is the whole artifact, so an empty one is indistinguishable from a
// clean corpus, and a reader who sees only the merge request would be told
// the lint passed when it never ran.
func writeGitLab(w io.Writer, report Report) error {
	entries := make([]gitlabFinding, 0, len(report.Findings)+1)
	if report.Error != "" {
		entries = append(entries, gitlabFinding{
			Description: report.Error,
			CheckName:   "ptah-lint",
			Fingerprint: gitlabFingerprint(lint.Finding{Rule: "ptah-lint", Message: report.Error}, 0),
			Severity:    "blocker",
			Location:    gitlabLocation{Path: gitlabErrorPath(report), Lines: gitlabLines{Begin: 1}},
		})
	}
	seen := make(map[string]int)
	for _, finding := range report.Findings {
		finding.File = reportPath(finding.File)
		key := fmt.Sprintf("%s\x00%s\x00%d\x00%s", finding.Rule, finding.File, finding.Line, finding.Message)
		occurrence := seen[key]
		seen[key] = occurrence + 1
		entries = append(entries, gitlabFinding{
			Description: fmt.Sprintf("%s: %s", finding.Rule, finding.Message),
			CheckName:   finding.Rule,
			Fingerprint: gitlabFingerprint(finding, occurrence),
			Severity:    gitlabSeverity(finding.Severity),
			Location: gitlabLocation{
				Path:  finding.File,
				Lines: gitlabLines{Begin: gitlabBeginLine(finding.Line)},
			},
		})
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(entries)
}

// gitlabErrorPath is where a run-level failure is anchored. The migration
// directory is the subject of the failure when the report names one.
func gitlabErrorPath(report Report) string {
	if report.Dir != "" {
		return reportPath(report.Dir)
	}
	return "."
}

func writeSARIF(w io.Writer, report Report) error {
	rules, ruleIndexes := sarifRules(report.Findings)
	results := make([]sarifResult, 0, len(report.Findings))
	for _, finding := range report.Findings {
		artifactURI := sarifArtifactURI(finding.File)
		artifactLocation := sarifArtifactLocation{URI: artifactURI}
		if isRelativeURI(artifactURI) {
			artifactLocation.URIBaseID = "%SRCROOT%"
		}
		location := sarifLocation{
			PhysicalLocation: sarifPhysicalLocation{
				ArtifactLocation: artifactLocation,
				Region:           &sarifRegion{StartLine: sarifStartLine(finding.Line)},
			},
		}
		results = append(results, sarifResult{
			RuleID:              finding.Rule,
			RuleIndex:           ruleIndexes[finding.Rule],
			Level:               sarifLevel(finding.Severity),
			Message:             sarifMessage{Text: fmt.Sprintf("%s: %s", finding.Title, finding.Message)},
			Locations:           []sarifLocation{location},
			PartialFingerprints: sarifPartialFingerprints(finding, artifactURI),
		})
	}

	// Error is an operational failure. A completed run can also exit
	// nonzero when findings meet the requested threshold.
	var invocations []sarifInvocation
	if report.Error != "" {
		invocations = []sarifInvocation{{
			ExecutionSuccessful: false,
			Notifications:       []sarifNotification{{Level: "error", Message: sarifMessage{Text: report.Error}}},
		}}
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(sarifReport{
		Version: "2.1.0",
		Schema:  "https://json.schemastore.org/sarif-2.1.0.json",
		Runs: []sarifRun{{
			Invocations: invocations,
			Tool: sarifTool{Driver: sarifDriver{
				Name:           "ptah migrations lint",
				InformationURI: "https://github.com/stokaro/ptah",
				Rules:          rules,
			}},
			OriginalURIBaseIDs: map[string]sarifArtifactLocation{
				"%SRCROOT%": {URI: "file:///"},
			},
			Results: results,
		}},
	})
}

func sarifRules(findings []lint.Finding) ([]sarifRule, map[string]int) {
	byCode := make(map[string]lint.Finding)
	for _, finding := range findings {
		if _, ok := byCode[finding.Rule]; !ok {
			byCode[finding.Rule] = finding
		}
	}
	codes := make([]string, 0, len(byCode))
	for code := range byCode {
		codes = append(codes, code)
	}
	slices.Sort(codes)
	rules := make([]sarifRule, 0, len(codes))
	indexes := make(map[string]int, len(codes))
	for i, code := range codes {
		indexes[code] = i
		finding := byCode[code]
		// The rule's name is its SARIF id; SARIF's own name is the readable
		// title.
		rules = append(rules, sarifRule{
			ID:               code,
			Name:             finding.Title,
			ShortDescription: sarifMessage{Text: finding.Title},
			DefaultConfig:    sarifDefaultConfig{Level: sarifLevel(finding.Severity)},
		})
	}
	return rules, indexes
}

func sarifLevel(severity lint.Severity) string {
	return risk.SARIFLevel(severity)
}

func sarifArtifactURI(file string) string {
	name := reportPath(file)
	if filepath.IsAbs(name) {
		return fileURI(name)
	}
	return (&url.URL{Path: name}).String()
}

// reportPath gives CI annotations and fingerprints a common path,
// relative to the working directory when the file is under it.
func reportPath(file string) string {
	if file == "" {
		return ""
	}
	cleaned := filepath.Clean(file)
	if filepath.IsAbs(cleaned) {
		if wd, err := os.Getwd(); err == nil {
			if rel, err := filepath.Rel(wd, cleaned); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return filepath.ToSlash(rel)
			}
		}
		return filepath.ToSlash(cleaned)
	}
	return path.Clean(filepath.ToSlash(file))
}

// fileURI renders an absolute, already-slashed path as a file: URI.
//
// The leading slash is not decoration. A Windows absolute path slashes to
// "C:/a/b.sql", which has no leading "/", and url.URL.String() writes "//"
// before such a Path -- so the result is "file://C:/a/b.sql", where every SARIF
// consumer reads "C:" as the authority and the drive letter becomes a
// hostname. Unix paths already begin with a slash and were therefore correct by
// accident, which is why no runner noticed.
//
// It takes the slashed path rather than reading the caller's filepath, so the
// Windows answer is reachable from a test on any operating system: the branch
// above only runs for a path filepath.IsAbs accepts, and a drive path is not
// absolute on a Unix runner.
func fileURI(slashed string) string {
	return (&url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(slashed, "/")}).String()
}

func isRelativeURI(uri string) bool {
	parsed, err := url.Parse(uri)
	return err == nil && parsed.Scheme == "" && !strings.HasPrefix(uri, "/")
}

func sarifStartLine(line int) int {
	if line > 0 {
		return line
	}
	return 1
}

func sarifPartialFingerprints(finding lint.Finding, artifactURI string) map[string]string {
	hash := sha256.New()
	fmt.Fprintf(hash, "%s\x00%s\x00%d\x00%s", finding.Rule, artifactURI, sarifStartLine(finding.Line), finding.Message)
	return map[string]string{
		"primaryLocationLineHash": hex.EncodeToString(hash.Sum(nil))[:32],
	}
}

func writeText(w io.Writer, report Report) {
	if report.Error != "" {
		fmt.Fprintf(w, "error: %s\n", report.Error)
		return
	}
	if len(report.Findings) == 0 {
		fmt.Fprintln(w, "No lint findings.")
		return
	}
	for _, finding := range report.Findings {
		fmt.Fprintln(w, lint.Describe(finding))
	}
	fmt.Fprintf(w, "\n%d finding(s).\n", len(report.Findings))
}

func writeGitHubActions(w io.Writer, report Report) {
	if report.Error != "" {
		fmt.Fprintf(w, "::error::%s\n", escapeGHData(report.Error))
		return
	}
	for _, finding := range report.Findings {
		level := "warning"
		switch finding.Severity {
		case lint.SeverityError:
			level = "error"
		case lint.SeverityInfo:
			level = "notice"
		}
		file := escapeGHProperty(reportPath(finding.File))
		message := escapeGHData(fmt.Sprintf("%s: %s", finding.Rule, finding.Message))
		if finding.Line > 0 {
			fmt.Fprintf(w, "::%s file=%s,line=%d::%s\n", level, file, finding.Line, message)
			continue
		}
		fmt.Fprintf(w, "::%s file=%s::%s\n", level, file, message)
	}
}

func escapeGHData(s string) string {
	s = strings.ReplaceAll(s, "%", "%25")
	s = strings.ReplaceAll(s, "\r", "%0D")
	s = strings.ReplaceAll(s, "\n", "%0A")
	return s
}

func escapeGHProperty(s string) string {
	s = escapeGHData(s)
	s = strings.ReplaceAll(s, ":", "%3A")
	s = strings.ReplaceAll(s, ",", "%2C")
	return s
}

// ErrorReport returns the report shape used for validation and usage errors.
func ErrorReport(failOn, msg string) Report {
	return Report{
		Failed:           true,
		FailureThreshold: failOn,
		Findings:         make([]lint.Finding, 0),
		Error:            msg,
	}
}

// ParseFormat reads the value of --format and rejects an unknown native report
// format.
func ParseFormat(value string) (string, error) {
	return flagvalue.OneOf("format", value, FormatText, FormatJSON, FormatGitHubActions, FormatSARIF, FormatGitLab)
}

// ParseFailOn reads the value of --fail-on and rejects an unknown failure
// threshold.
func ParseFailOn(value string) (string, error) {
	return flagvalue.OneOf("fail-on", value, FailOnError, FailOnAny, FailOnNone)
}

// canonicalDialect resolves an accepted --dialect spelling to the name the lint
// engine compares against. Returning the resolved value rather than validating
// in place is deliberate: lint matches Rule.Dialects and picks its lexer by
// exact comparison, so `--dialect pgx` left as written would run every check
// except the PostgreSQL ones and still exit 0.
func canonicalDialect(dialect string, served schemaext.TargetResolver) (string, error) {
	canonical, ok := lintdialect.CanonicalIn(dialect, served)
	if !ok {
		return "", fmt.Errorf("invalid --dialect value %q: expected %s", dialect, lintdialect.Expected)
	}
	return canonical, nil
}

func validateDir(dir string) error {
	info, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("migrations directory %s: %w", dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("migrations directory %s: not a directory", dir)
	}
	return nil
}

// compatSchemaScope returns the schema boundary the run analyzes within, which
// is empty — everything under review — on every surface but the
// Atlas-compatible one.
//
// The split is the point. On ptah-compat the pinned community binary is the
// contract and it reviews only what the dev URL covers, so matching it means
// scoping. The native surface has no such contract and its linter reads SQL
// text rather than a diff, so an object the dev database does not carry is
// still an object the migration destroys.
func compatSchemaScope(profile lint.CompatibilityProfile, devURL string) string {
	if profile != lint.CompatibilityProfileAtlas {
		return ""
	}
	return schemaselection.FromURL(devURL).Scope
}

// declaration is what the operator said about the server, and whether it could
// be resolved yet.
type declaration struct {
	// resolved is the target, empty when resolution waits for a connection.
	resolved lint.Target
	// deferred is what only a connection can settle. See [deferredTarget].
	deferred deferredTarget
}

// declaredTarget resolves the server a lint run plans against from what the
// operator declared, in the order a declaration outranks another: the flag,
// then the lint configuration. A dev database is not consulted for the version
// here -- it answers later, and only when neither of these did.
//
// Resolution waits for the connection when nothing but the dev URL named the
// dialect, because a URL scheme is not a product: a `mysql://` connection can
// reach MariaDB and a `postgres://` one CockroachDB or YugabyteDB.
// Resolving `10.11.6-MariaDB` against the scheme would refuse a pair that is
// correct, and a CockroachDB version would select the PostgreSQL ladder.
func declaredTarget(opts Options, cfg *lint.Config, dialect string) (declaration, error) {
	version := cfg.ServerVersion
	if opts.Changed.ServerVersion {
		version = opts.ServerVersion
	}
	// A run with a dev database and no dialect of its own lets the connection
	// name the product, so the rules follow the server rather than the scheme.
	deferred := deferredTarget{
		dialect: namedDialect(opts, cfg) == "" && strings.TrimSpace(opts.DevURL) != "",
	}
	if version != "" && deferred.dialect {
		deferred.version = version
		return declaration{deferred: deferred}, nil
	}
	if _, builtIn := lintdialect.Canonical(dialect); !builtIn {
		// An engine that is not a built-in lint dialect reached here through
		// the run's runtime or its provider selection, which accepted it. This
		// linter holds no capability ladder for it, so the target names the
		// engine and leaves the capabilities to its owner, which judges the
		// statements. A version would have to select capabilities nothing
		// here holds, so it is refused rather than dropped; a dev database's
		// session states them.
		if version != "" {
			resolved, err := servertarget.Resolve(dialect, version)
			if err != nil {
				return declaration{}, fmt.Errorf("lint server-version: %w", err)
			}
			return declaration{resolved: lint.Target{Dialect: dialect, Version: version, Capabilities: resolved.Capabilities, Note: resolved.Note},
				deferred: deferred}, nil
		}
		return declaration{resolved: lint.Target{Dialect: dialect}, deferred: deferred}, nil
	}
	target, err := lint.ResolveTarget(dialect, version)
	if err != nil {
		return declaration{}, err
	}
	return declaration{resolved: target, deferred: deferred}, nil
}

// deferredTarget is what the run could not settle before it connected.
//
// Both halves are deferred for the same reason: a URL scheme is not a product.
// The version waits because `10.11.6-MariaDB` resolved against `mysql` would
// refuse a correct pair; the dialect waits because the scheme would choose one
// product's rules for another product's server.
type deferredTarget struct {
	// version is the declared server version whose dialect only a connection
	// can name, empty when the run did not defer one.
	version string
	// dialect says the operator named no dialect, so the connection's product
	// decides which rules run.
	dialect bool
}

// dialectFrom returns the product to lint as, empty when the run named a
// dialect itself or the connection reported none this linter has rules for.
func (d deferredTarget) dialectFrom(server *serverTargetCollector) string {
	if !d.dialect {
		return ""
	}
	return server.learnedDialect()
}

// namedDialect is the dialect the operator named, empty when only the dev
// URL's scheme suggested one.
func namedDialect(opts Options, cfg *lint.Config) string {
	if opts.Changed.Dialect {
		return opts.Dialect
	}
	return cfg.Dialect
}

// Only runs that replay a migration can compare its before and after states.
func enableObjectCapture(devURL string, options *lint.Options) {
	if devURL != "" && lint.UsesDatabaseChanges(options.RuleConfigs) {
		options.DatabaseChanges = make(map[string]lint.DatabaseChange)
	}
}
