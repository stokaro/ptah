package atlas

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/config/projectconfig"
	"ptah.run/core/planext"
	"ptah.run/core/plangraph"
	"ptah.run/core/platform"
	"ptah.run/core/schemaext"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/atlas/internal/atlaslint"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/migrateflags"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/devreach"
	"ptah.run/internal/envbool"
	"ptah.run/internal/featureselect"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/mysqldefiner"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/pathguard"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/sqlschema"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/urlname"
	migrationlint "ptah.run/migration/lint"
	"ptah.run/migration/migrator"
)

// atlasSchemaApplyRuntime is what the verb plans, applies and lints with. One
// runtime serves all three, so a provider that serves the target's engine
// splits and judges the statements it planned.
type atlasSchemaApplyRuntime interface {
	atlasschema.PlanRuntime
	migrationlint.Runtime
}

type atlasSchemaApplyOptions struct {
	checks      projectconfig.Config
	runtime     atlasSchemaApplyRuntime
	url         string
	filePaths   []string
	toURLs      []string
	devURL      string
	dryRun      bool
	autoApprove bool
	format      string
	exclude     []string
	txMode      string
	schemas     []string
	include     []string
	planURL     string
	lockTimeout time.Duration
	lock        atlasLockOptions
	edit        bool
	skipLint    bool
	policy      atlascompatpolicy.Policy
	// formatOutput is derived at run time: true when --format was passed or
	// atlas.hcl provides format.schema.apply.
	formatOutput bool
	// lintPolicy is the atlas.hcl lint block, resolved at run time. It decides
	// both which rules the plan is linted against and whether there is a lint
	// pass at all.
	lintPolicy projectconfig.LintConfig
	// toSources is toURLs with the variable scope each one carries, filled only
	// when the desired state came from the project's own schema sources. The
	// saved-plan path loads local files directly instead of classifying them,
	// so this is the only way an atlas.hcl `data "hcl_schema" { vars }` reaches
	// it.
	toSources []schemafile.Source
	// devServerDisposable is what devdocker.DisposableServerDeclared resolved
	// for this run.
	devServerDisposable bool
	// excludeSources names the project file for the exclude selectors the
	// env supplied; see [effectiveAtlasExclude].
	excludeSources atlasfilter.ExcludeSources
	// includeSource names the project list behind include when the env supplied
	// it, and is empty when --include did; see [effectiveAtlasInclude].
	includeSource string
}

// takeProjectSelection fills the run's exclude, include and schema selections
// from the selected env, where the command line leaves them to it.
func (o *atlasSchemaApplyOptions) takeProjectSelection(cmd *cobra.Command, cfg projectconfig.Config) (err error) {
	o.exclude, o.excludeSources = effectiveAtlasExclude(cmd, o.exclude, cfg)
	if o.include, o.includeSource, err = effectiveAtlasInclude(cmd, o.include, cfg); err != nil {
		return err
	}
	o.schemas, err = effectiveAtlasSchemas(cmd, o.schemas, cfg)
	return err
}

type atlasSchemaApplyDisplayError struct {
	text string
	err  error
}

func (e atlasSchemaApplyDisplayError) Error() string { return e.text }
func (e atlasSchemaApplyDisplayError) Unwrap() error { return e.err }

type atlasSchemaApplyDiagnosticPath struct {
	authored  string
	resolved  string
	directory bool
	members   []atlasSchemaApplyDiagnosticPath
}

const atlasSchemaApplyHCLContext = "load --to schema: parse HCL schema: "

// displayAtlasSchemaApplyError renders a desired-schema HCL parse failure the
// way the pinned community binary v1.3.0 renders it.
//
// Two measured differences, both display-only (#1235 cell 9.13). The loader's
// context pair is dropped, and the diagnostic's leading path is rendered
// relative to the working directory when the operator wrote a relative --to.
// The pinned binary echoes the path in the form it was given: `file://fx/b.hcl`
// reports `fx/b.hcl`, `file://./fx/b.hcl` reports `fx/b.hcl` too, and an
// absolute --to reports the absolute path — which already matched, so the
// rewrite must not fire for it.
//
// toURLs is the resolved --to set. A run with none, or one whose values are all
// absolute or non-local, gets the prefix half alone.
func displayAtlasSchemaApplyError(err error, toURLs []string) error {
	if !strings.HasPrefix(err.Error(), atlasSchemaApplyHCLContext) {
		return err
	}
	return displayAtlasSchemaApplyErrorFrom(err, atlasSchemaApplyDiagnosticPaths(toURLs))
}

// displayAtlasSchemaApplyErrorFrom contains the deterministic display
// adaptation. Keeping the authored/resolved pairs explicit lets the unit
// contour exercise the composed error without touching the filesystem; the
// process-level integration test covers URL decoding and symlink resolution.
func displayAtlasSchemaApplyErrorFrom(err error, paths []atlasSchemaApplyDiagnosticPath) error {
	message, found := strings.CutPrefix(err.Error(), atlasSchemaApplyHCLContext)
	if !found {
		return err
	}
	message = atlasSchemaApplyRelativeDiagnosticFrom(message, paths)
	return atlasSchemaApplyDisplayError{text: message, err: err}
}

// atlasSchemaApplyRelativeDiagnostic rewrites the leading absolute path of an
// HCL diagnostic back to the working-directory-relative form, for the one --to
// value that produced it.
//
// The match is anchored and exact: the message must begin with the resolved
// absolute path followed by the ':' that starts the HCL position, so a
// diagnostic about some other file, or one that merely mentions the path, is
// left alone. A --to that is already absolute is skipped, because the pinned
// binary reports an absolute path for it and this surface already agrees.
// atlasSchemaApplyRelativeDiagnosticFrom contains the deterministic comparison
// used after the loader context has been removed.
func atlasSchemaApplyRelativeDiagnosticFrom(message string, paths []atlasSchemaApplyDiagnosticPath) string {
	for _, path := range paths {
		rest, found := strings.CutPrefix(message, path.resolved+":")
		if found {
			return path.authored + ":" + rest
		}
		if !path.directory {
			continue
		}
		if mapped := atlasSchemaApplyRelativeDiagnosticFrom(message, path.members); mapped != message {
			return mapped
		}
		member, found := strings.CutPrefix(message, path.resolved+string(filepath.Separator))
		if !found {
			continue
		}
		memberPath, position, found := strings.Cut(member, ":")
		if !found || memberPath == "" {
			continue
		}
		return filepath.Join(path.authored, memberPath) + ":" + position
	}
	return message
}

// atlasSchemaApplyDiagnosticPaths derives the same resolved paths used by the
// schema loader while retaining the decoded, normalized relative spelling for
// Atlas-compatible display. This matters for URL-escaped names and in-tree
// symlinks: a lexical workdir join does not match the loader's diagnostic.
func atlasSchemaApplyDiagnosticPaths(toURLs []string) []atlasSchemaApplyDiagnosticPath {
	paths := make([]atlasSchemaApplyDiagnosticPath, 0, len(toURLs))
	for _, raw := range toURLs {
		authored, err := schemafile.LocalFilePath(raw)
		if err != nil || filepath.IsAbs(authored) {
			continue
		}
		resolved, err := pathguard.ResolveCLIPath(authored)
		if err != nil {
			continue
		}
		info, err := os.Stat(resolved)
		if err != nil {
			continue
		}
		paths = append(paths, atlasSchemaApplyDiagnosticPath{
			authored:  filepath.Clean(authored),
			resolved:  resolved,
			directory: info.IsDir(),
			members:   atlasSchemaApplyDirectoryDiagnosticPaths(authored, resolved, info),
		})
	}
	return paths
}

// atlasSchemaApplyDirectoryDiagnosticPaths records the loader's resolved path
// for each supported entry while retaining the authored directory-entry
// spelling. The loader selects entries by their authored extension, then
// selects the parser after resolving a symlink, so both .hcl and .sql names
// can produce an HCL diagnostic.
// os.ReadDir returns filename order, matching the loader, so two symlinks to
// the same malformed target map to the first entry the loader attempts.
func atlasSchemaApplyDirectoryDiagnosticPaths(authored, resolved string, info os.FileInfo) []atlasSchemaApplyDiagnosticPath {
	if !info.IsDir() {
		return nil
	}
	entries, err := os.ReadDir(resolved)
	if err != nil {
		return nil
	}
	members := make([]atlasSchemaApplyDiagnosticPath, 0, len(entries))
	for _, entry := range entries {
		extension := strings.ToLower(filepath.Ext(entry.Name()))
		if entry.IsDir() || (extension != ".hcl" && extension != ".sql") {
			continue
		}
		memberResolved, err := pathguard.ResolveCLIPath(filepath.Join(resolved, entry.Name()))
		if err != nil {
			continue
		}
		members = append(members, atlasSchemaApplyDiagnosticPath{
			authored: filepath.Join(filepath.Clean(authored), entry.Name()),
			resolved: memberResolved,
		})
	}
	return members
}

func newAtlasSchemaApplyCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	opts := atlasSchemaApplyOptions{
		policy: policy,
		// The pinned community binary accepts lint policy in atlas.hcl but
		// does not run a plan-lint pass during schema apply. Full compatibility
		// retains Ptah's Pro-like pre-apply lint gate. Strict mode has no such
		// pass, so it refuses an authored apply policy before work instead of
		// silently dropping the operator's safety contract.
		skipLint: policy.IsStrictCE(),
	}
	cmd := &cobra.Command{
		Use:   "apply",
		Short: "Apply a desired schema to a database",
		Long: `Atlas OSS ` + "`atlas schema apply`" + ` command path.

Compares a live database from --url with the --to desired state and applies the
generated schema changes directly to the target database. --to accepts local
file:// schema files with .hcl, .yaml, .yml, .sql, or .dbml extensions, one directly
connectable database URL whose live schema becomes the desired state, one
migration directory (a file:// directory containing atlas.sum) replayed on the
required --dev-url dev database, or one env://<attribute> reference (src,
schema.src, url, dev, migration.dir) resolved through the evaluated atlas.hcl
env. All --to values must be one source kind; unsupported schemes such as
atlas:// fail before the target database is touched. When --env is set, the
selected atlas.hcl env can provide url, schema.src, dev, exclude, schema.mode,
format.schema.apply, and supported diff policy values. With --edit the planned
SQL opens in $VISUAL or $EDITOR before the plan is shown and approved, and the
edited SQL is what gets applied. With --plan file://<path>, a pre-approved
local plan file is executed instead of re-planning; both the Atlas
` + "`.plan.hcl`" + ` format and Ptah's native ` + "`.plan.json`" + ` format are accepted, detected
by content. A JSON plan is verified against its recorded source fingerprint
(a drifted target refuses as stale) and may run without --to. An Atlas-format
plan requires --to, exactly as Atlas does: its hashes are
Atlas-computed and Ptah cannot recompute them, so the plan is verified
semantically instead — the plan is replayed on a dev database (--dev-url, or
an ephemeral SQLite dev database for SQLite targets) starting from the
target's current schema, and the reached state must equal the --to desired
state before the target is touched. After every --plan apply with a desired
state available, the end state is verified again on the target and a mismatch
fails loudly; registry plan URLs are not supported. A lock serializes
concurrent applies against one target: a session advisory lock on PostgreSQL,
YugabyteDB 2025.1 and later, MySQL, MariaDB, and SQL Server, a row lock on
Oracle, and the lock service of an executable provider that offers one.
--lock-timeout bounds how long acquisition waits (empty waits indefinitely),
and every other target proceeds unlocked with a note. A --to that is not already a live database — a schema
file, a schema directory, a migration directory, or an env:// reference to one
of those — requires --dev-url, exactly as ` + "`schema inspect`" + ` and ` + "`schema diff`" + `
do; a database --to needs none. Before the target is touched, --dev-url
rehearses the exact ordered plan on the dev database: the dev database is
reset, the target's current schema is recreated on it, and a failed rehearsal
refuses the apply with the target unchanged. The rehearsal runs under --dry-run
too, so a dry run cannot report a plan the real apply refuses.
--schema and --include positively select
what both comparison sides see: --schema names define the schema universe,
--include selectors pick top-level resources inside it, and --exclude plus
env.schema.mode subtract from the result. A selected object that depends on
an unselected object refuses the plan with an explicit diagnostic instead of
emitting incomplete SQL. An --include selection that matches neither the
target nor the desired state refuses the apply: there is nothing to apply, and
reporting a synced schema would claim success for work that did not happen.

When the selected atlas.hcl env declares a ` + "`lint`" + ` policy, the planned
SQL is linted against exactly the rules that policy names before anything is
executed, and a finding the policy rates as an error refuses the apply.
--skip-lint runs the apply without that check. A project with no lint policy
has no lint pass to skip, so --skip-lint changes nothing there.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			// Resolved before any early return: only an apply whose desired
			// state is a migration directory replays, and a malformed
			// declaration must fail the others too.
			disposable, err := devdocker.DisposableServerDeclared()
			if err != nil {
				return cmdutil.Fail(cmd, err)
			}
			opts.devServerDisposable = disposable
			if err := dbcli.TrustReplaySQLDeclared(cmd); err != nil {
				return cmdutil.Fail(cmd, err)
			}
			if opts.policy.IsStrictCE() && cmd.Flags().Changed("plan") {
				return failAtlasStrictCompatGate(cmd, "ptah-compat schema apply --plan")
			}
			if opts.policy.IsStrictCE() && cmd.Flags().Changed("include") {
				return failAtlasStrictCompatGate(cmd, "ptah-compat schema apply --include")
			}
			return runAtlasSchemaApply(cmd, opts)
		},
	}
	if policy.IsStrictCE() {
		cmd.Long = strictAtlasSchemaApplyLong()
	}
	flags := cmd.Flags()
	flags.StringVarP(&opts.url, "url", "u", "", "Database URL to apply to")
	flags.StringSliceVar(&opts.toURLs, "to", nil, "Desired schema target URL")
	flags.StringSliceVarP(&opts.filePaths, atlasFileFlagName, atlasFileFlagShorthand, nil, "File or directory containing HCL or SQL files")
	flags.StringVar(&opts.devURL, "dev-url", "", "Dev database URL used by Atlas for planning")
	flags.BoolVar(&opts.dryRun, "dry-run", false, "Show planned changes without applying them")
	flags.BoolVar(&opts.autoApprove, "auto-approve", false, "Skip interactive approval")
	registerAtlasFormat(cmd, &opts.format, "Atlas Go template output format")
	flags.StringArrayVar(&opts.exclude, "exclude", nil, "Schema objects to exclude from apply")
	flags.StringVar(&opts.txMode, "tx-mode", string(migrator.MigrationTxModeFile), "Transaction mode: file or none")
	registerAtlasSchemaFlag(flags, &opts.schemas, "Schemas to apply when database URLs are used", policy)
	flags.StringArrayVar(&opts.include, "include", nil, "Schema objects to include in apply")
	dbcli.RefuseEmptyListEnv(flags, "exclude", dbcli.OmittedExclude)
	dbcli.RefuseEmptyListEnv(flags, "include", dbcli.OmittedInclude)
	flags.StringVar(&opts.planURL, "plan", "", "URL to a pre-planned migration (e.g., file://<name>"+atlasschema.PlanFileSuffixHCL+" or file://<name>"+atlasschema.PlanFileSuffix+")")
	dbcli.RefuseEmptyValueEnv(flags, "plan", "compute a new plan")
	flags.BoolVar(&opts.edit, "edit", false, "Open the generated SQL in an editor")
	registerAtlasLockTimeoutFlag(flags, &opts.lockTimeout, "Timeout for acquiring the database lock; zero or less tries it once")
	if !policy.IsStrictCE() {
		registerAtlasLockNameFlag(flags, &opts.lock)
		registerAtlasSkipLockFlag(flags, &opts.lock)
		flags.BoolVar(&opts.skipLint, "skip-lint", false, "Skip linting the planned migration")
	}
	if err := cmdflags.DisableEnvBinding(flags, "auto-approve"); err != nil {
		panic(err)
	}
	if err := flags.MarkHidden(atlasFileFlagName); err != nil {
		panic(err)
	}
	cmd.MarkFlagsMutuallyExclusive(atlasFileFlagName, "to")
	// --dry-run and --auto-approve contradict each other: one asks for the plan
	// and no execution, the other for execution with no prompt. The pinned
	// community binary refuses the pair at exit 1 while Ptah printed the
	// plan at exit 0 (stokaro/ptah#1231 case 5). Nothing is lost by refusing:
	// --auto-approve had no effect on a run that executes nothing, so the pair
	// never reached a behavior that --dry-run alone does not have.
	//
	// The question is what the operator typed, which is why this is not
	// cmd.MarkFlagsMutuallyExclusive. That reads pflag's Changed bit, and
	// Ptah's environment binding sets Changed when it applies PTAH_DRY_RUN, so
	// the group refused `--auto-approve` alone whenever that variable was
	// exported -- a command line the pinned binary accepts at exit 0, refused
	// here because of a variable that binary does not have, with a message
	// naming a flag absent from the command. PTAH_DRY_RUN is a documented Ptah
	// capability on this surface and compatibility does not remove it: with the
	// variable set and --auto-approve typed the run does what --dry-run alone
	// does, printing the plan and applying nothing. The wording below is
	// cobra's own, which is where that binary's identical sentence comes from.
	cmd.PreRunE = func(cmd *cobra.Command, _ []string) error {
		return cmdflags.MutuallyExclusiveOnCommandLine(cmd.Flags(), "dry-run", "auto-approve")
	}
	cmdutil.ConfigureCommandArgs(cmd, atlasSchemaApplyArgs(&opts.url))
	return cmd
}

func atlasSchemaApplyArgs(url *string) cobra.PositionalArgs {
	positionalArgs := cmdutil.NoPositionalArgsHint("name the database with -u/--url and the desired schema with --to")
	return func(cmd *cobra.Command, args []string) error {
		if err := sqlitevirtual.ValidateExplicitURLToggle(*url); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		return positionalArgs(cmd, args)
	}
}

func strictAtlasSchemaApplyLong() string {
	return `Atlas OSS ` + "`atlas schema apply`" + ` command path.

Compares the live database from --url with the --to desired state and applies
the generated changes. A local desired schema or migration directory requires
--dev-url so the plan can be rehearsed before the target is touched. --dry-run
prints the plan without applying it, and --auto-approve skips the prompt.

Strict compatibility exposes only the pinned Community Edition command and
flag surface. The Pro-only --plan execution path is community-gated, and the
default ptah-compat policy retains Ptah's complete plan, lint, and lock
capabilities.`
}

// withAtlasSchemaApplyPolicy sets the fields of runtime that the compatibility
// policy decides, and answers the result.
//
// A schema file written for another tool must not be refused over a name this
// parser does not model, so unknown HCL names are ignored on the full surface.
// Strict mode refuses them, plans SET NOT NULL without the fill from a
// column's declared default as Atlas CE does, and refuses content the Community
// Edition cannot represent.
func withAtlasSchemaApplyPolicy(
	runtime atlasschema.ApplyRuntimeOptions,
	policy atlascompatpolicy.Policy,
) atlasschema.ApplyRuntimeOptions {
	runtime.IgnoreUnknownHCLNames = policy.IgnoreUnknownHCLNames()
	runtime.SQLTypeNames = sqlschema.EngineTypeNames
	runtime.UnrequestedSchemas = atlasUnrequestedSchemas(policy)
	runtime.OmitNullBackfill = !policy.FillsNullRowsWithDefault()
	runtime.ValidateDesiredSchema = policy.ValidateDesiredSchema
	runtime.ValidateCurrentSchema = policy.ValidateInspectedSchema
	runtime.ValidateLiveObject = atlasLiveSchemaObjectValidator(policy)
	runtime.ValidateLocalSchemaSource = policy.ValidateLocalSchemaSource
	return runtime
}

// checkAtlasSchemaApplyDevURL refuses a --dev-url naming no driver before
// anything is contacted, then one of a dialect other than --url's, and then one
// nothing answers on. The pinned community binary opens the dev database
// on every `schema apply` it is given one, whatever --to names, and fails
// before it plans; see [devreach]. A --url whose scheme names no dialect skips
// the dialect check, and the connection to --url refuses it next.
func checkAtlasSchemaApplyDevURL(ctx context.Context, url, devURL string) error {
	if err := atlasDevURLDriverDiagnostic(ctx, devURL); err != nil {
		return err
	}
	dialect, err := atlasurl.DialectFromURL(url)
	if err != nil {
		dialect = ""
	}
	_, err = devreach.Server(ctx, dialect, urlname.Names{}, devURL, dbcli.DefaultConnectTimeout)
	return err
}

// classifiedAtlasApplyTo classifies --to for a refusal decided before the dev
// database is contacted. validateAtlasSchemaApplyOptions refused a source that
// does not classify already, so an error here classifies as nothing.
func classifiedAtlasApplyTo(ctx context.Context, opts atlasSchemaApplyOptions, projectEnv atlassource.ProjectEnv) atlassource.Set {
	set, err := atlassource.ClassifySet("--to", opts.toURLs, projectEnv, dbschema.NativeSources(ctx))
	if err != nil {
		return atlassource.Set{}
	}
	return set
}

func runAtlasSchemaApply(cmd *cobra.Command, opts atlasSchemaApplyOptions) error {
	if cmd.Flags().Changed("plan") && strings.TrimSpace(opts.planURL) == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--plan must not be empty"))
	}
	// Before the first early return, so a malformed value fails every apply.
	requests, err := resolveAtlasPlanningRequests()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := sqlitevirtual.ValidateExplicitURLToggle(opts.url); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.runtime, err = atlasRuntime(cmd.Context(), append([]string{opts.url}, opts.toURLs...), opts.devURL)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	formatOutput := cmd.Flags().Changed("format")
	policy := atlasschema.DiffPolicy{}
	projectCfg, loaded, err := loadAtlasProjectConfigForCommand(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if !opts.policy.IsStrictCE() {
		parent := cmd.Context()
		cmd.SetContext(projectCfg.WithSchemaData(parent))
		defer cmd.SetContext(parent)
	}
	if opts.autoApprove && !opts.dryRun && projectCfg.Lint.Review != "" {
		return cmdutil.Fail(cmd, fmt.Errorf("auto-approve is not allowed when a lint policy is set to %q", projectCfg.Lint.Review))
	}
	if loaded {
		if err := opts.policy.ValidateSchemaApplyConfig(projectCfg); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		opts.url = dbcli.EffectiveString(
			cmd,
			"url",
			opts.url,
			projectCfg.StringValue(projectconfig.StringDatabaseURL),
		)
		opts.devURL = dbcli.EffectiveString(
			cmd,
			"dev-url",
			opts.devURL,
			projectCfg.StringValue(projectconfig.StringDevURL),
		)
		opts.toURLs = effectiveStringArray(cmd, "to", opts.toURLs, projectCfg.SchemaSources)
		if err := opts.takeProjectSelection(cmd, projectCfg); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		formatValue := projectCfg.StringValue(projectconfig.StringFormatSchemaApply)
		opts.format = dbcli.EffectiveString(cmd, "format", opts.format, formatValue)
		formatOutput = formatOutput || formatValue.Present
		policy = atlasschema.ProjectDiffPolicy(projectCfg)
		opts.lintPolicy = projectCfg.Lint
		opts.checks = projectCfg
	}
	policy = requests.applyTo(policy)
	opts.formatOutput = formatOutput
	if err := validateAtlasSchemaApplyFormat(opts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The toggle belongs to every SQLite apply invocation. Resolve it as soon
	// as the effective target URL is known, before classifying or executing a
	// desired source. Invalid non-SQLite URLs retain their Atlas-compatible
	// diagnostics below.
	if dialect, dialectErr := atlasurl.DialectFromURL(opts.url); dialectErr == nil {
		if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	// projectToURLs is the desired-state URL list this run took from the
	// project's schema sources, and stays nil when --to or --file supplied it.
	// See [atlasProjectSourceURLs].
	//
	// It is resolved BEFORE the saved-plan branch below, and the two arms after
	// it are not: `--plan` verifies the plan against this same desired state,
	// so it needs these resolved URLs and their variable scope, while env://src
	// is a desired state that path has never expanded and an empty --to there
	// means "verify nothing", which is a capability rather than an oversight.
	if loaded {
		opts.toURLs, opts.toSources, err = atlasSchemaApplyProjectFileSources(cmd, opts, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	if strings.TrimSpace(opts.planURL) != "" {
		return runAtlasSchemaApplyPlanFile(cmd, opts, policy)
	}
	if loaded && !cmd.Flags().Changed("to") && !cmd.Flags().Changed(atlasFileFlagName) &&
		atlasExpandedDesiredState(projectCfg) != "" {
		opts.toURLs = []string{"env://src"}
	}
	if cmd.Flags().Changed(atlasFileFlagName) {
		opts.toURLs = opts.filePaths
	}

	projectEnv := atlassource.ProjectEnv{}
	if loaded {
		projectEnv, err = atlasSourceProjectEnv(cmd, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		projectEnv.ProjectSourceURLs = atlasProjectSourceURLs("--to", atlasSchemaFileSourceURLs(opts.toSources))
	}
	if err := validateAtlasSchemaApplyOptions(cmd, opts, projectEnv); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	migrationSourceValidator := opts.policy.MigrationSourceValidator(opts.devURL)
	var preparedTo *atlassource.Set
	if migrationSourceValidator != nil {
		toSet, err := atlassource.ClassifySet("--to", opts.toURLs, projectEnv, dbschema.NativeSources(cmd.Context()))
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		if err := toSet.ValidateLocalSchemaSources(opts.policy.ValidateLocalSchemaSource); err != nil {
			return cmdutil.Fail(cmd, fmt.Errorf("load --to schema: %w", err))
		}
		toSet, err = toSet.PrepareMigrationSource(migrationSourceValidator)
		if err != nil {
			return cmdutil.Fail(cmd, fmt.Errorf("load --to schema: %w", err))
		}
		preparedTo = &toSet
	}
	txMode, err := parseAtlasTxMode(opts.txMode, atlasSchemaApplyTxModes)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	lockTimeout := atlasLockWait(opts.lockTimeout)
	lockRequest, err := resolveAtlasLockRequest(cmd, opts.lock)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The dev-database requirement lands after the flag-shape checks above and
	// before the target database is contacted, which is the order the community
	// binary reports in: an unparseable --tx-mode or --lock-timeout is named
	// there even when --dev-url is also missing.
	//
	// The driver verdict on a value that WAS given comes first, because it is
	// the one that binary reports regardless of what --to turned out to be:
	// measured on 2026-08-13, `--to` a database and `--dev-url notadriver://x`
	// answers `sql/sqlclient: unknown driver "notadriver"` there, on the argv
	// where ensureAtlasSchemaApplyDevURL below deliberately exempts the source.
	if err := checkAtlasSchemaApplyDevURL(contextOrBackground(cmd), opts.url, opts.devURL); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := ensureAtlasSchemaApplyDevURL(contextOrBackground(cmd), opts, projectEnv); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// A SQLite --url names a file, and opening it creates the file. The pinned
	// community binary checks the dev database before it touches a file
	// target: a dev database that holds a table is refused and no target file
	// appears, even when the target's directory does not exist. A server target
	// is contacted first there, and in checkAtlasApplyTarget (stokaro/ptah#3955).
	if atlasurl.NamesAFile(opts.url) {
		if err := refuseUncleanAtlasApplyDev(cmd, opts, projectEnv); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), dbcli.DefaultConnectTimeout)
	defer cancel()
	conn, err := dbschema.ConnectToServer(connectCtx, opts.url)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("connect to --url: %w", err))
	}
	defer dbschema.CloseAndWarn(conn)
	if err := checkAtlasApplyTarget(cmd, conn, opts, projectEnv); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	// After the before-work policy preflight above, the apply lock is held across
	// the authoritative target reinspection, planning, simulation, confirmation,
	// and execution, so the plan cannot go stale between planning and applying.
	// The deferred release covers every exit path.
	applyLock, err := acquireAtlasSchemaApplyLock(cmd, conn, lockRequest, lockTimeout)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer releaseAtlasSchemaApplyLock(cmd, applyLock)
	if policy.ForDialect(conn.Info().Dialect).NotNullLockSafe && !cmd.Flags().Changed("tx-mode") {
		txMode = migrator.MigrationTxModeNone
	}
	noteAtlasSchemaApplyLockUnsupported(cmd, opts.lock, applyLock, conn.Info().Dialect)

	return runUnderAtlasSchemaApplyLock(cmd, applyLock.Run, func(progress *atlasApplyProgress) (string, error) {
		schemaVars, err := atlasVarFlagValues(cmd)
		if err != nil {
			return "", err
		}
		plan, err := atlasschema.PrepareApply(cmd.Context(), conn, withAtlasSchemaApplyPolicy(atlasschema.ApplyRuntimeOptions{
			Shape:                   planext.StatementShapeCatalog,
			Runtime:                 opts.runtime,
			ProjectRoots:            atlasRowFileRoots(cmd),
			DevURL:                  opts.devURL,
			ToURLs:                  opts.toURLs,
			Exclude:                 opts.exclude,
			ExcludeSources:          opts.excludeSources,
			Schemas:                 opts.schemas,
			Include:                 opts.include,
			IncludeSource:           opts.includeSource,
			Policy:                  policy,
			TxMode:                  txMode,
			DryRun:                  opts.dryRun,
			ProjectEnv:              projectEnv,
			PreparedTo:              preparedTo,
			Diagnostics:             cmd.ErrOrStderr(),
			ValidateMigrationSource: migrationSourceValidator,
			Vars:                    schemaVars,
			DevServerDisposable:     opts.devServerDisposable,
		}, opts.policy))
		if err != nil {
			// The pinned community binary v1.3.0 reports the HCL diagnostic itself
			// for this command. The loader's two context wrappers are useful on the
			// native surface, but they are extra bytes on the compatibility boundary.
			// Strip only that measured pair so every unrelated apply error retains
			// its existing context (stokaro/ptah#1235 cell 9.13).
			return "", displayAtlasSchemaApplyError(err, opts.toURLs)
		}
		if !plan.HasChanges() {
			return progress.noChanges(cmd, opts, conn, txMode, plan)
		}
		if plan.HasNativeUnits() || plan.HasInputReferences() {
			if err := opts.checks.SchemaCheck(nil); err != nil {
				return "", err
			}
			return applyAtlasNativeSchemaPlan(cmd, opts, conn, plan, txMode)
		}

		sqlText, statements, err := atlasApplySQL(cmd.Context(), plan, opts, conn.Info())
		if err != nil {
			return "", err
		}

		if err := opts.checks.SchemaCheck(statements); err != nil {
			return "", err
		}
		formattedPlan := ""
		if formatOutput {
			report := atlasApplyDocument(opts, conn.Info().Dialect, statements, plan.Comments(), plan.ExplainingLines())
			formattedPlan, err = progress.prepareOutput(cmd.OutOrStdout(), opts, report, txMode, conn)
			if err != nil {
				return "", err
			}
		}
		if err := plan.PreflightExecution(sqlText); err != nil {
			return "", err
		}
		if !formatOutput {
			if err := printAtlasApplyPreview(cmd.OutOrStdout(), plan, opts, sqlText); err != nil {
				return "", err
			}
		}
		// The lint verdict covers the statements that would run, edits included,
		// and lands before the --dry-run exit so a dry run reports the same refusal
		// the real apply would.
		if err := lintAtlasSchemaApplyPlan(cmd.Context(), opts, conn.Info().Dialect, statements); err != nil {
			return "", err
		}
		// Both gates that can refuse this plan sit ABOVE the --dry-run exit, for
		// the same reason the lint verdict does: a dry run exists so a plan can be
		// checked before it is committed to, and a dry run that exits 0 on a plan
		// the real apply refuses turns a CI gate into a false green. The cheap
		// local policy check keeps running first, so the error a user sees when
		// both would fail does not depend on whether --dry-run was passed.
		if err := atlasTransactionDiagnostic(plan.PreflightSQLTransaction(statements)); err != nil {
			return "", err
		}
		if err := mysqldefiner.Check(cmd.Context(), conn, "", statements); err != nil {
			return "", err
		}
		// The dev database rehearses the exact ordered statements that would be
		// applied — including edited SQL — and a failed rehearsal refuses the
		// apply before the target is touched.
		if err := plan.SimulateOnDev(cmd.Context(), opts.simulation(statements)); err != nil {
			return "", err
		}
		if err := plan.CheckStatements(cmd.Context(), statements); err != nil {
			return "", fmt.Errorf("apply schema changes: %w", err)
		}
		if opts.dryRun {
			return "", nil
		}

		ok, err := confirmAtlasSchemaApply(cmd, opts, formattedPlan, ratingOfAtlasSQL(cmd.Context(), plan, sqlText))
		if err != nil {
			return "", err
		}
		if !ok {
			return "", nil
		}

		if err := plan.ExecuteSQL(progress.observe(cmd.Context()), sqlText); err != nil {
			return "", fmt.Errorf("apply schema changes: %w", err)
		}
		progress.completed = true
		if formatOutput {
			return "", nil
		}
		return "Schema apply completed successfully.", nil
	})
}

func (o atlasSchemaApplyOptions) simulation(statements []string) atlasschema.SimulateOptions {
	return atlasschema.SimulateOptions{
		DevURL:              o.devURL,
		TargetURL:           o.url,
		DesiredURLs:         o.toURLs,
		Statements:          statements,
		DevServerDisposable: o.devServerDisposable,
	}
}

// atlasSchemaApplyDesiredSources is the desired state of a run, as sources.
//
// toSources when the project supplied it, so each file sees its own
// `data "hcl_schema" { vars }`; the plain URLs otherwise, which keep the run's
// --var. Same rule, same reason as
// [ptah.run/internal/atlassource.ProjectEnv.SuppliedSource].
func atlasSchemaApplyDesiredSources(opts atlasSchemaApplyOptions) []schemafile.Source {
	if len(opts.toSources) > 0 {
		return opts.toSources
	}
	sources := make([]schemafile.Source, 0, len(opts.toURLs))
	for _, rawURL := range opts.toURLs {
		sources = append(sources, schemafile.Source{URL: rawURL})
	}
	return sources
}

// atlasSchemaApplyProjectFileURLs resolves the desired state a run took from
// the project's own schema FILES, and reports it a second time as the
// provenance record.
//
// The provenance is a return value rather than the same condition re-tested at
// the classification site, because the two spellings would drift: a URL the
// operator typed on --to or --file keeps flag-variable precedence, and a URL
// this function substituted from the env carries that env's
// `data "hcl_schema" { vars }` scope. See [atlasProjectSourceURLs].
//
// An env whose desired state is an external schema program is NOT resolved
// here. That shape is spelled env://src and expanded during classification,
// which attaches its own scope, and the caller substitutes it after the
// saved-plan branch because a saved plan verifies against local files only.
func atlasSchemaApplyProjectFileSources(
	cmd *cobra.Command,
	opts atlasSchemaApplyOptions,
	projectCfg projectconfig.Config,
) (toURLs []string, toSources []schemafile.Source, err error) {
	if cmd.Flags().Changed("to") || cmd.Flags().Changed(atlasFileFlagName) {
		if strings.TrimSpace(opts.planURL) != "" {
			return opts.toURLs, atlasProjectSchemaFileSources(projectCfg, opts.toURLs, nil), nil
		}
		return opts.toURLs, nil, nil
	}
	if len(projectCfg.SchemaSources) == 0 {
		return opts.toURLs, nil, nil
	}
	if expanded := atlasExpandedDesiredState(projectCfg); expanded != "" {
		// A saved plan verifies against local schema files only, so it cannot
		// take a composition; refusing names the construct, where passing the
		// marker on would refuse it as a reserved scheme.
		if strings.TrimSpace(opts.planURL) != "" {
			return nil, nil, fmt.Errorf(
				"schema apply --plan does not support atlas.hcl %s desired state yet; pass --to explicitly", expanded)
		}
		return opts.toURLs, nil, nil
	}
	urls, err := atlasProjectConfigSchemaURLs(cmd, opts.toURLs)
	if err != nil {
		return nil, nil, fmt.Errorf("atlas.hcl schema.src: %w", err)
	}
	return urls, atlasProjectSchemaFileSources(projectCfg, urls, projectCfg.SchemaSourceVars), nil
}

// atlasSchemaFileSourceURLs reads the URL back out of each source, for the one
// consumer that wants the plain list: the classification-time provenance
// record. See [atlasProjectSourceURLs].
func atlasSchemaFileSourceURLs(sources []schemafile.Source) []string {
	urls := make([]string, 0, len(sources))
	for _, source := range sources {
		urls = append(urls, source.URL)
	}
	return urls
}

// runAtlasSchemaApplyPlanFile executes a pre-approved local plan file instead
// of re-planning. A native JSON plan is verified against its recorded source
// fingerprint: a drifted target refuses to execute, which is the entire value
// of a pre-approved plan. An Atlas-format `.plan.hcl` plan carries hashes
// Ptah cannot recompute, so it is verified semantically against the required
// --to desired state instead: the plan is rehearsed on a dev database from
// the target's current schema and must reach exactly the desired state.
// Whenever a desired state is available, the end state is verified again on
// the target after the apply.
func runAtlasSchemaApplyPlanFile(cmd *cobra.Command, opts atlasSchemaApplyOptions, policy atlasschema.DiffPolicy) error {
	if err := validateAtlasSchemaApplyPlanOptions(cmd, opts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// A saved plan is a Ptah capability the community binary does not offer,
	// and its `-- atlas:txmode` directives are refused against a global `all`,
	// so `all` is not `file` here and the native parser decides the value.
	txMode, err := migrateflags.ParseMigrationTxMode(opts.txMode)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	lockTimeout := atlasLockWait(opts.lockTimeout)
	lockRequest, err := resolveAtlasLockRequest(cmd, opts.lock)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	path, err := atlasSchemaApplyPlanFilePath(opts.planURL)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	plan, planFormat, err := atlasschema.ReadExecutionPlanDocument(cmd.Context(), opts.runtime, path)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// A plan carrying `-- atlas:txmode` says how it is to be executed, and it
	// says so from the artifact the operator reviewed. It is resolved against
	// --tx-mode under the same rule a migration file's directive answers to,
	// through the function the native `ptah schema apply --plan` calls too:
	// the directive wins, except under --tx-mode all, where the combination is
	// refused rather than silently decided (stokaro/ptah#1700).
	txMode, err = atlasschema.ResolvePlanTxMode(txMode, path, plan.SQL())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// Atlas requires the desired state to verify a plan file; the Atlas plan
	// format has nothing else to verify against, so the compat tree mirrors
	// Atlas's contract and error for it.
	if planFormat == atlasschema.PlanFormatHCL && len(opts.toURLs) == 0 {
		return cmdutil.Fail(cmd, fmt.Errorf("the flag %q is required to verify the provided plan", "to"))
	}
	if len(opts.toURLs) > 0 {
		if err := ensureLocalSchemaURLs("--to", opts.toURLs); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}

	connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), dbcli.DefaultConnectTimeout)
	defer cancel()
	// The URL is read as `schema plan` read it, a whole MySQL or MariaDB
	// server included, so a plan saved for a server is verified and applied
	// against the same read. A dev database beside a server is refused as the
	// computed apply refuses it: the plan is rehearsed there, and a plan for a
	// server reaches the dev database's other databases.
	conn, err := dbschema.ConnectToServer(connectCtx, opts.url)
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("connect to --url: %w", err))
	}
	defer dbschema.CloseAndWarn(conn)
	plan, err = plan.ForPlanSession(cmd.Context(), opts.runtime, conn.Info())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := atlasschema.RefuseServerDevDatabase(cmd.Context(), conn.Info(), opts.devURL,
		classifiedAtlasApplyTo(cmd.Context(), opts, atlassource.ProjectEnv{}), opts.runtime.HCL()); err != nil {
		return cmdutil.Fail(cmd, err)
	}

	schemaVars, err := atlasVarFlagValues(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	var desired *schemamodel.Database
	if len(opts.toURLs) > 0 {
		schemaScope, schemaScopeFlag := schemafile.ScopeFromURLs(opts.devURL, opts.url, "url")
		// The sources, so a desired state the env selected through
		// `data "hcl_schema"` is verified against the values that block
		// supplies. The plan itself was computed from them.
		desired, err = schemafile.LoadSources(cmd.Context(), atlasSchemaApplyDesiredSources(opts), schemafile.Options{
			Contexts: opts.runtime, DatabaseURL: conn.Info().URL,
			YAML:                  opts.runtime.YAML(),
			SQL:                   opts.runtime.SQL(),
			HCL:                   opts.runtime.HCL(),
			CoverageVocabulary:    opts.runtime.CoverageVocabulary(),
			Relations:             featureselect.RelationsOf(opts.runtime),
			Dialect:               conn.Info().Dialect,
			NameFolding:           conn.Info().NameFolding,
			IgnoreUnknownHCLNames: opts.policy.IgnoreUnknownHCLNames(),
			SQLTypeNames:          sqlschema.EngineTypeNames,
			SchemaScope:           schemaScope,
			SchemaScopeFlag:       schemaScopeFlag,
			Vars:                  schemaVars,
		})
		if err != nil {
			return cmdutil.Fail(cmd, fmt.Errorf("load --to schema: %w", err))
		}
		if err := opts.policy.ValidateDesiredSchema(desired); err != nil {
			return cmdutil.Fail(cmd, fmt.Errorf("load --to schema: %w", err))
		}
	}

	// The plan verification is the serialized target inspection of the
	// pre-approved plan path, so the lock is held before it and released on
	// every exit path.
	applyLock, err := acquireAtlasSchemaApplyLock(cmd, conn, lockRequest, lockTimeout)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	defer releaseAtlasSchemaApplyLock(cmd, applyLock)
	if policy.ForDialect(conn.Info().Dialect).NotNullLockSafe && !cmd.Flags().Changed("tx-mode") {
		txMode = migrator.MigrationTxModeNone
	}
	noteAtlasSchemaApplyLockUnsupported(cmd, opts.lock, applyLock, conn.Info().Dialect)

	return runUnderAtlasSchemaApplyLock(cmd, applyLock.Run, func(progress *atlasApplyProgress) (string, error) {
		// A JSON plan always carries a fingerprint contract; a Ptah-written
		// `.plan.hcl` carries one too (round-trip). Foreign Atlas hashes cannot be
		// recomputed locally, so those plans rely on the rehearsal gate. The
		// fingerprint shape is not a security boundary — the derivation is public
		// — so it only ever adds a check, never removes one.
		// The Atlas plan format has no place for the request to round stored
		// values, so an HCL plan takes it from this run, as the plan's rounding
		// review below does. Without it the statements' type changes are read
		// as a plan saved without the request, and PTAH_ALLOW_VALUE_ROUNDING=1
		// cannot apply an HCL plan that rounds.
		if planFormat == atlasschema.PlanFormatHCL {
			plan.ValueRoundingAllowed = policy.AllowValueRounding
		}
		// A plan whose fingerprint cannot be recomputed still runs its own
		// statements, so the type changes they make are read from them.
		if planFormat == atlasschema.PlanFormatJSON || atlasschema.IsNativeFingerprint(plan.FromFingerprint) {
			if plan, err = atlasschema.VerifyPlanTarget(cmd.Context(), conn, plan, opts.runtime); err != nil {
				return "", err
			}
		} else if plan, err = atlasschema.ReadPlanStatements(cmd.Context(), conn, plan, opts.runtime); err != nil {
			return "", err
		}
		omissionnote.Report(cmd.Context(), cmd.ErrOrStderr(), plan.Omissions)

		if !plan.HasChanges() {
			atlasschema.WriteUnitReports(cmd.OutOrStdout(), nil, plan.Annotations)
			return nothingPlannedMessage(len(plan.Annotations)), nil
		}
		// The Atlas plan format records no column type change whose rows the
		// planning read, so they are read from the desired state here, and
		// again before the first statement runs.
		if planFormat == atlasschema.PlanFormatHCL {
			plan, err = atlasschema.ReviewPlanRoundings(cmd.Context(), conn, desired, plan, opts.devURL, opts.runtime, policy)
			if err != nil {
				return "", err
			}
		}
		if plan.HasNative() || plan.HasInputReferences() {
			if err := opts.checks.SchemaCheck(nil); err != nil {
				return "", err
			}
			return applyAtlasNativePlanFile(cmd, opts, conn, plan, txMode, desired, policy)
		}

		// Retain the saved boundaries for display, policy validation, rehearsal,
		// and execution. Provider execution units must not be split by host SQL
		// grammar after their requirements have been checked.
		statements := plan.StatementSQL()

		if err := opts.checks.SchemaCheck(statements); err != nil {
			return "", err
		}
		formattedPlan := ""
		if opts.formatOutput {
			report := atlasApplyDocument(opts, conn.Info().Dialect, statements, nil, nil)
			formattedPlan, err = progress.prepareOutput(cmd.OutOrStdout(), opts, report, txMode, conn)
			if err != nil {
				return "", err
			}
		}
		if err := plan.PreflightTransaction(txMode, conn); err != nil {
			return "", err
		}
		if !opts.formatOutput {
			printAtlasSchemaApplyPlan(cmd.OutOrStdout(), plan.SQL())
		}
		// A pre-approved plan file is still SQL this command is about to run
		// against the target, so the project's lint policy applies to it too.
		// Exempting it would make --skip-lint inert on the one path an operator is
		// most likely to be scripting.
		if err := lintAtlasSchemaApplyPlan(cmd.Context(), opts, conn.Info().Dialect, statements); err != nil {
			return "", err
		}
		if err := validateAtlasSchemaApplyDiffPolicy(txMode, conn.Info(), statements); err != nil {
			return "", err
		}
		if err := mysqldefiner.Check(cmd.Context(), conn, "", statements); err != nil {
			return "", err
		}
		// The rehearsal runs on --dry-run too: a dry run is how an operator
		// test-drives a plan, and it would be useless if verifying a foreign plan
		// required committing to apply it.
		if err := rehearseAtlasSchemaApplyPlan(cmd, conn, rehearsePlanParams{
			schemas: plan.Schemas, diffPolicy: policy,
			runtime:             opts.runtime,
			policy:              rehearseWhenUnverified,
			format:              planFormat,
			statements:          statements,
			transactions:        plan.OwnerTransactions(),
			desired:             desired,
			include:             plan.Include,
			supportSchemas:      plan.SupportSchemas,
			exclude:             plan.Exclude,
			placedSchema:        plan.PlacedSchema,
			txMode:              txMode,
			devURL:              opts.devURL,
			targetURL:           opts.url,
			desiredURLs:         opts.toURLs,
			devServerDisposable: opts.devServerDisposable,
		}); err != nil {
			return "", err
		}
		if err := atlasschema.CheckApplyStatements(cmd.Context(), conn, statements); err != nil {
			return "", fmt.Errorf("apply schema changes: %w", err)
		}
		if opts.dryRun {
			return "", nil
		}

		ok, err := confirmAtlasSchemaApply(cmd, opts, formattedPlan, func() (atlasschema.PlanRating, error) {
			return plan.Rating(cmd.Context(), opts.runtime, conn.Info().Dialect)
		})
		if err != nil {
			return "", err
		}
		if !ok {
			return "", nil
		}

		conn.SchemaWriter().SetDryRun(false)
		if err := plan.Execute(progress.observe(cmd.Context()), conn, txMode); err != nil {
			return "", fmt.Errorf("apply schema changes: %w", err)
		}
		progress.completed = true
		// The semantic end-state verification mirrors Atlas: always on whenever a
		// desired state is available, with no flag to disable it.
		if desired != nil {
			if err := atlasschema.VerifyAppliedPlanState(cmd.Context(), conn, desired, plan, opts.devURL, opts.runtime, policy); err != nil {
				return "", err
			}
		}
		if opts.formatOutput {
			return "", nil
		}
		return "Schema apply completed successfully.", nil
	})
}

// rehearsePlanParams carries the plan-file rehearsal inputs derived from the
// loaded plan document and from the command's URLs.
//
// The URLs travel in the struct rather than in a command-options argument so
// that `schema apply --plan` and `schema plan validate` reach the rehearsal
// through one function. The rehearsal is the only gate standing between a
// foreign plan file and a dev database, so a second call site that could drift
// from this one is not worth the convenience.
type rehearsePlanParams struct {
	schemas    []string
	diffPolicy atlasschema.DiffPolicy
	runtime    engine.SchemaRuntime
	// policy selects whether a plan whose fingerprint already verified may
	// skip the replay.
	policy         planRehearsalPolicy
	format         atlasschema.PlanFormat
	statements     []string
	transactions   [][]plangraph.Transaction
	desired        *schemamodel.Database
	include        []string
	supportSchemas []string
	exclude        []string
	// placedSchema is the plan's [atlasschema.PlanFile.PlacedSchema].
	placedSchema string
	txMode       migrator.MigrationTxMode
	// devURL is the operator-supplied dev database, empty when none was given.
	devURL string
	// targetURL is the database the plan applies to; the simulation refuses a
	// dev URL that resolves to it.
	targetURL string
	// desiredURLs are the --to sources, refused as dev databases for the same
	// reason.
	desiredURLs []string
	// devServerDisposable is the operator's declaration that the server devURL
	// names is the run's own; see [atlasschema.SimulateOptions.DevServerDisposable].
	devServerDisposable bool
}

// planRehearsalPolicy selects how hard the dev-database replay is required.
type planRehearsalPolicy uint8

const (
	// rehearseAlways replays every plan format. `schema plan validate` uses
	// it: the verb has no other effect, so a skipped replay would silently
	// answer a narrower question than the one it was asked. A plan can carry a
	// matching from-fingerprint and still not reach --to, and for a validate
	// verb that is the interesting failure.
	//
	// It is deliberately the zero value: a rehearsePlanParams literal that
	// forgets to set policy then gets the STRONGER verification. The other
	// order fails open, and the thing being skipped is the only gate between a
	// foreign plan file and a dev database.
	rehearseAlways planRehearsalPolicy = iota
	// rehearseWhenUnverified replays only what the fingerprint contract cannot
	// already vouch for. `schema apply --plan` uses it: a native JSON plan
	// whose source fingerprint matched this exact database, applied by the
	// operator to their own target, gains nothing from a dev replay.
	rehearseWhenUnverified
)

// planRehearsalDecision is what the dev-database policy resolved to for one
// plan apply.
type planRehearsalDecision struct {
	// skip reports that no rehearsal runs.
	skip bool
	// devURL is the dev database to rehearse on; empty with ephemeral set
	// means the caller must create a throwaway SQLite dev database.
	devURL string
	// ephemeral requests a throwaway SQLite dev database.
	ephemeral bool
}

// resolveAtlasSchemaApplyPlanRehearsal decides how a plan file gets rehearsed.
// The plan format decides, never the fingerprint: the `sha256:` shape is
// public and forgeable, so it must not be able to switch a verification off.
//
//   - An Atlas-format plan is always rehearsed. Its hashes are Atlas-computed
//     and unverifiable locally, so the replay is the only from-state gate.
//     SQLite targets get a throwaway dev database for free (it is just a temp
//     file); every other dialect requires --dev-url, which every measured
//     Atlas invocation passes anyway.
//   - A native JSON plan already passed its fingerprint check, so under
//     rehearseWhenUnverified it is rehearsed only when a dev database was
//     requested explicitly. Under rehearseAlways it is rehearsed like any
//     other plan.
func resolveAtlasSchemaApplyPlanRehearsal(
	policy planRehearsalPolicy,
	format atlasschema.PlanFormat,
	dialect,
	devURL string,
	desired *schemamodel.Database,
) (planRehearsalDecision, error) {
	if desired == nil {
		// Without a desired state there is nothing to verify the replay
		// against, so there is no rehearsal to run.
		return planRehearsalDecision{skip: true}, nil
	}
	devURL = strings.TrimSpace(devURL)
	if devURL != "" {
		return planRehearsalDecision{devURL: devURL}, nil
	}
	if policy == rehearseWhenUnverified && format != atlasschema.PlanFormatHCL {
		// A native JSON plan without a dev database is not rehearsed, so the
		// escape lint — which only runs in front of a dev-database replay —
		// does not see it either. That is deliberate, not an oversight: a JSON
		// plan is Ptah-authored, its source fingerprint has already been
		// verified against this exact database, and its statements are applied
		// to the operator's own target, which is the one database the operator
		// is unambiguously entitled to change. The lint exists to protect a
		// dev database from a foreign document; neither half of that applies
		// here. Do not "fix" this by linting the target apply: it would refuse
		// legitimate operator-authored SQL with no security gain.
		return planRehearsalDecision{skip: true}, nil
	}
	if platform.NormalizeDialect(dialect) == platform.SQLite {
		return planRehearsalDecision{ephemeral: true}, nil
	}
	if policy == rehearseAlways {
		return planRehearsalDecision{}, fmt.Errorf(
			"verifying a plan file requires a dev database: the plan is verified by replaying it on a dev "+
				"database and comparing the reached state with --to; pass --dev-url with a %s dev database URL",
			dialect)
	}
	return planRehearsalDecision{}, fmt.Errorf(
		"verifying an Atlas plan file requires a dev database: the plan's from/to hashes are Atlas-computed "+
			"and Ptah cannot recompute them, so the plan is verified by replaying it on a dev database and "+
			"comparing the reached state with --to; pass --dev-url with a %s dev database URL",
		dialect)
}

// rehearseAtlasSchemaApplyPlan runs the pre-apply semantic verification of a
// plan file when the policy calls for it.
func rehearseAtlasSchemaApplyPlan(
	cmd *cobra.Command,
	conn *dbschema.DatabaseConnection,
	params rehearsePlanParams,
) error {
	if err := schemaext.RequireRuntime(cmd.Context(), params.runtime); err != nil {
		return err
	}
	decision, err := resolveAtlasSchemaApplyPlanRehearsal(
		params.policy, params.format, conn.Info().Dialect, params.devURL, params.desired)
	if err != nil {
		return err
	}
	if decision.skip {
		return nil
	}
	devURL := decision.devURL
	if decision.ephemeral {
		ephemeralURL, cleanup, err := atlasschema.NewEphemeralSQLiteDev()
		if err != nil {
			return err
		}
		defer cleanup()
		devURL = ephemeralURL
	}
	return atlasschema.RehearsePlanStatements(cmd.Context(), conn, params.statements, params.desired, atlasschema.PlanRehearsalOptions{
		Schemas: params.schemas, Policy: params.diffPolicy,
		Runtime:             params.runtime,
		DevURL:              devURL,
		TargetURL:           params.targetURL,
		DesiredURLs:         params.desiredURLs,
		Include:             params.include,
		SupportSchemas:      params.supportSchemas,
		Exclude:             params.exclude,
		PlacedSchema:        params.placedSchema,
		TxMode:              params.txMode,
		OwnerTransactions:   params.transactions,
		DevServerDisposable: params.devServerDisposable,
	})
}

// validateAtlasSchemaApplyPlanOptions rejects flags that would recompute or
// reshape the pre-approved plan: the plan file already fixes the exclude
// patterns, the planned schema objects, and the exact SQL that was reviewed.
// --to and --dev-url combine with --plan the way Atlas
// combines them: --to names the desired state the plan is verified against
// and --dev-url hosts the pre-apply rehearsal.
//
// The --url wording here is a consistency choice, not an oracle match, and the
// distinction is deliberate: measured on 2026-08-13, the pinned community
// binary v1.3.0 answers `schema apply --plan` with
// `Abort: 'atlas schema apply --plan' is not supported by the community
// version.` whether --url is absent, empty or unopenable, so this branch has no
// row to match. It carries the same spelling as the plan-free path above so one
// verb does not answer the same mistake two ways depending on a flag that
// changes nothing about the mistake.
func validateAtlasSchemaApplyPlanOptions(cmd *cobra.Command, opts atlasSchemaApplyOptions) error {
	if strings.TrimSpace(opts.url) == "" {
		return atlasRequiredURLError(atlasRequiredURLPlural)
	}
	if err := atlasDatabaseURLDiagnostic(contextOrBackground(cmd), opts.url); err != nil {
		return err
	}
	conflicts := []struct {
		flag   string
		reason string
	}{
		{atlasFileFlagName, "the plan file already fixes the desired state; name the verification desired state with --to"},
		{"exclude", "the plan file records the exclude patterns it was computed with"},
		{"edit", "a pre-approved plan must execute exactly as reviewed; recompute the plan with `schema plan` instead"},
		{atlasSchemaFlagName, "the plan file already fixes the planned schema objects"},
		{"include", "the plan file already fixes the planned schema objects"},
	}
	// The plan fixes its scope. The env cannot narrow a saved plan.
	if opts.includeSource != "" {
		return dbcli.RefuseInclude(opts.includeSource, "atlas schema apply --plan")
	}
	for _, conflict := range conflicts {
		if cmd.Flags().Changed(conflict.flag) {
			return fmt.Errorf("atlas schema apply --plan cannot be combined with --%s: %s", conflict.flag, conflict.reason)
		}
	}
	if cmd.Flags().Changed("dev-url") && len(opts.toURLs) == 0 {
		return fmt.Errorf("atlas schema apply --plan with --dev-url requires --to: the rehearsal verifies the plan against the desired schema state")
	}
	return nil
}

// atlasSchemaApplyPlanFilePath resolves a --plan URL to a local plan-file
// path. Registry URLs (for example atlas://repo/plans/name) are rejected:
// Ptah has no plan registry, and the open replacement is a local plan file.
func atlasSchemaApplyPlanFilePath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if strings.Contains(trimmed, "://") && !fileurl.Is(trimmed) {
		return "", fmt.Errorf("atlas schema apply accepts registry plan URLs like %q, but Ptah has no plan registry; "+
			"pass a local plan file saved by `schema plan` as --plan file://<path>", raw)
	}
	path, err := schemafile.LocalFilePath(trimmed)
	if err != nil {
		return "", fmt.Errorf("--plan %q: %w", raw, err)
	}
	return path, nil
}

// ratingOfAtlasSQL rates the text a person is about to approve, when the prompt asks.
func ratingOfAtlasSQL(ctx context.Context, plan atlasschema.ApplyRuntimePlan, sqlText string) func() (atlasschema.PlanRating, error) {
	return func() (atlasschema.PlanRating, error) { return plan.RatingOfSQL(ctx, sqlText) }
}

// confirmAtlasSchemaApply asks for the approval. The plan's rating goes to standard
// error, so standard output holds the bytes it holds without one. The pinned community
// binary rates nothing at its prompt, so strict mode leaves the rating out.
func confirmAtlasSchemaApply(cmd *cobra.Command, opts atlasSchemaApplyOptions, formattedPlan string, rate func() (atlasschema.PlanRating, error)) (bool, error) {
	if opts.autoApprove {
		if !opts.formatOutput {
			fmt.Fprintln(cmd.OutOrStdout(), "Auto-approval enabled; applying schema changes.")
		}
		return true, nil
	}
	if opts.formatOutput && !strings.HasSuffix(formattedPlan, "\n") {
		fmt.Fprintln(cmd.OutOrStdout())
	}
	if !opts.policy.IsStrictCE() {
		atlasschema.WritePlanRating(cmd.ErrOrStderr(), rate)
	}
	return promptAtlasSchemaApplyConfirmation(cmd.OutOrStdout(), cmd.InOrStdin())
}

// lintAtlasSchemaApplyPlan refuses a plan the project's lint policy rates as an
// error, unless --skip-lint was passed.
//
// The pass exists only where a policy does. Atlas CE's `schema apply` neither
// lints nor registers --skip-lint (measured on the pinned community binary), so
// a project without a `lint` block keeps byte-identical CE behavior and
// --skip-lint has nothing to skip there. Where the block is present, the same
// severities that decide `migrate lint` decide this, which is the point: one
// policy, applied wherever SQL is about to reach a database.
func lintAtlasSchemaApplyPlan(ctx context.Context, opts atlasSchemaApplyOptions, dialect string, statements []string) error {
	if opts.skipLint || len(statements) == 0 {
		return nil
	}
	// The plan's statements are split by the target's owner, in the runtime
	// the verb planned with: a provider that serves the target's engine owns
	// its split and its rules here too.
	findings, err := atlasschema.LintPlan(ctx, opts.runtime, statements, atlasSchemaApplyLintOptions(opts, dialect))
	if err != nil {
		return err
	}
	if len(findings) == 0 {
		return nil
	}
	return fmt.Errorf(
		"the planned changes are refused by the atlas.hcl lint policy:%s\nreview the plan, or rerun with --skip-lint to apply it anyway",
		atlaslint.FormatPlanLintFindings(findings, dialect))
}

func atlasSchemaApplyLintOptions(opts atlasSchemaApplyOptions, dialect string) atlasschema.PlanLintOptions {
	rules := make(map[string]migrationlint.RuleConfig, len(opts.lintPolicy.RuleConfigs))
	for code, rule := range opts.lintPolicy.RuleConfigs {
		rules[code] = migrationlint.RuleConfig{
			Severity: migrationlint.Severity(rule.Severity),
			Exclude:  slices.Clone(rule.Exclude),
		}
	}
	return atlaslint.ApplyLintOptions(dialect, rules, opts.lintPolicy.DisabledRules)
}

// validateAtlasSchemaApplyDiffPolicy refuses a plan the transaction txMode
// opens cannot carry, in the terms the compatibility surface answers in.
//
// The recognition is atlasschema.PreflightApplyTransaction, which native
// `ptah schema apply` asks too: a substring scan for CONCURRENTLY saw one of
// the two shapes PostgreSQL refuses and let the other one -- an enum value
// added and used in the same plan -- reach the server, where it failed with a
// bare 55P04 that named neither the statement nor the flag (stokaro/ptah#3326).
//
// Only the sentence is compat's own. A concurrent index here came from a diff
// policy the project configured, so the refusal names that setting; every other
// finding keeps the shared wording, which already names the statement and the
// flag.
func validateAtlasSchemaApplyDiffPolicy(
	txMode migrator.MigrationTxMode,
	info catalog.ServerInfo,
	statements []string,
) error {
	if len(statements) == 0 {
		return nil
	}
	return atlasTransactionDiagnostic(atlasschema.PreflightApplyTransaction(info.Dialect, info.Capabilities, txMode, statements))
}

func atlasTransactionDiagnostic(err error) error {
	var refusal *atlasschema.TransactionPreflightError
	if !errors.As(err, &refusal) {
		return err
	}
	if setting := concurrentIndexPolicySetting(refusal.Finding.Statement.SQL); setting != "" {
		return fmt.Errorf("atlas.hcl %s requires --tx-mode none for schema apply", setting)
	}
	return err
}

// concurrentIndexPolicySetting names the diff policy that produced a statement
// PostgreSQL refuses to run inside a transaction block, or "" when the
// statement is safe to wrap.
//
// The UNIQUE spelling is listed explicitly: a unique index renders as
// CREATE UNIQUE INDEX CONCURRENTLY, which a substring test for
// "CREATE INDEX CONCURRENTLY" does not see.
func concurrentIndexPolicySetting(statement string) string {
	upper := strings.ToUpper(statement)
	switch {
	case strings.Contains(upper, "CREATE INDEX CONCURRENTLY"),
		strings.Contains(upper, "CREATE UNIQUE INDEX CONCURRENTLY"):
		return "diff.concurrent_index.create"
	case strings.Contains(upper, "DROP INDEX CONCURRENTLY"):
		return "diff.concurrent_index.drop"
	default:
		return ""
	}
}

// editAtlasSchemaApplySQL round-trips the planned SQL through the operator's
// editor ($VISUAL, then $EDITOR) via a temporary file and returns the edited
// text, which replaces the prepared plan for display, policy validation, and
// execution.
func editAtlasSchemaApplySQL(ctx context.Context, sqlText string) (string, error) {
	return editAtlasSQL(ctx, "schema apply", sqlText)
}

// effectiveStringArray is the list a run uses for flagName: the project
// file's list when [projectListStandsIn] says it stands in for the flag,
// and the flag's values otherwise.
func effectiveStringArray(cmd *cobra.Command, flagName string, flagValues, configValues []string) []string {
	if !projectListStandsIn(cmd, flagName, configValues) {
		return flagValues
	}
	return slices.Clone(configValues)
}

// projectListStandsIn reports whether a list the project file sets replaces
// flagName: the command line did not pass the flag, and the file sets at
// least one value. [effectiveAtlasExclude] names the file as the source of
// the selectors exactly when this holds, so the list a run uses and the
// source a diagnostic names come from one decision.
func projectListStandsIn(cmd *cobra.Command, flagName string, configValues []string) bool {
	return !cmd.Flags().Changed(flagName) && len(configValues) > 0
}

func validateAtlasSchemaApplyOptions(
	cmd *cobra.Command,
	opts atlasSchemaApplyOptions,
	projectEnv atlassource.ProjectEnv,
) error {
	// Plural, and tested on the value rather than on cobra's Changed bit: the
	// pinned community binary answers `--url ""` here the same way it
	// answers an absent one, which is what separates this verb from
	// `schema clean`. See internal/cli/atlas/compat_url_diagnostic.go.
	if strings.TrimSpace(opts.url) == "" {
		return atlasRequiredURLError(atlasRequiredURLPlural)
	}
	if len(opts.toURLs) == 0 {
		return fmt.Errorf("--to is required")
	}
	// The URL's driver is settled after the desired state is required and
	// before anything is opened, because that is the measured order: with a
	// bad --url and no --to the pinned binary names the missing desired state,
	// and with both present it names the driver.
	if err := atlasDatabaseURLDiagnostic(contextOrBackground(cmd), opts.url); err != nil {
		return err
	}
	// Malformed or unsupported --include selectors fail before the target
	// database is contacted.
	if err := atlasfilter.ValidateIncludeSelectors(opts.include, opts.runtime.Selections()); err != nil {
		return atlasIncludeError(opts.includeSource, err)
	}
	// Classification rejects unsupported schemes and source conflicts before
	// the target database is contacted. The dev-database requirement is
	// [ensureAtlasSchemaApplyDevURL]'s, after the flag values are parsed. A
	// scheme an executable provider serves under the session names a database.
	_, err := atlassource.ClassifySet("--to", opts.toURLs, projectEnv, dbschema.NativeSources(contextOrBackground(cmd)))
	return err
}

// applyWithoutDevURLEnvVar restores planning a non-database desired state with
// no dev database at all.
//
// The default refuses it, because the community binary refuses it: `schema
// apply --to file://… --dry-run` and `--auto-approve` both fail there with
// `--dev-url cannot be empty`, while this binary planned AND applied. The
// capability is not deleted with the default, per AGENTS.md — compatibility
// never removes a capability — and it is an environment variable rather than a
// flag because the conformance cli-surface tier asserts flag parity, so a flag
// that binary does not register would break the promise this surface exists to
// keep.
//
// Native `ptah schema apply` never consults this: it has no parity contract and
// still plans a file desired state against the target without a dev database.
const applyWithoutDevURLEnvVar = "PTAH_ATLAS_APPLY_WITHOUT_DEV_URL"

// checkAtlasApplyTarget holds the refusals schema apply reports once it has
// contacted the target and before it takes the apply lock: a dev database
// beside a whole-server target, a target the strict CE policy cannot read, and
// a dev database that is not clean when the target is a server. A file
// target's dev database is checked before the connection, because opening the
// file creates it.
func checkAtlasApplyTarget(
	cmd *cobra.Command,
	conn *dbschema.DatabaseConnection,
	opts atlasSchemaApplyOptions,
	projectEnv atlassource.ProjectEnv,
) error {
	if err := atlasschema.RefuseServerDevDatabase(cmd.Context(), conn.Info(), opts.devURL, classifiedAtlasApplyTo(cmd.Context(), opts, projectEnv), opts.runtime.HCL()); err != nil {
		return err
	}
	if opts.policy.IsStrictCE() {
		if err := atlasschema.PreflightApplyTarget(
			atlasfilter.ReadScope(cmd.Context(), opts.runtime.Selections(), opts.exclude, nil),
			conn,
			opts.schemas,
			opts.policy.ValidateInspectedSchema,
			atlasLiveSchemaObjectValidator(opts.policy),
			opts.runtime,
		); err != nil {
			return displayAtlasSchemaApplyError(err, opts.toURLs)
		}
	}
	if atlasurl.NamesAFile(opts.url) {
		return nil
	}
	return refuseUncleanAtlasApplyDev(cmd, opts, projectEnv)
}

// ensureAtlasSchemaApplyDevURL requires --dev-url when the desired state is
// neither a live database nor a declarative schema file.
//
// The rule is scoped, not universal, and every boundary of the scope is
// measured against the pinned community binary rather than reasoned about:
//
//	--to                              community binary and this binary
//	sqlite://target.db                applies
//	file://schema.hcl, file://hcldir  applies
//	file://schema.sql, file://sqldir  --dev-url cannot be empty. See: …
//	file://migrations                 --dev-url cannot be empty. See: …
//
// The second row is the one a rule about FILES gets wrong: an HCL desired state
// is already a schema definition and needs nothing replayed, so refusing it
// breaks `schema apply` for the most common Atlas source there is. A fixture
// using only a SQL file cannot separate a rule about FILES from a rule about
// SQL, which is why the table above carries both. The refusal is
// [atlasEmptyDevURLError]'s linked sentence, measured on 2026-09-26 on
// PostgreSQL for all three refused shapes (stokaro/ptah#3680).
//
// `schema inspect` and `schema diff` refuse BOTH formats on both binaries, so
// they are not this rule and are deliberately left alone
// (internal/atlasschema/inspect_source.go).
//
// The refusal comes after the flag values are parsed, as on the pinned binary:
// with a bad --tx-mode or --lock-timeout it names the flag first. That binary
// connects to --url before it asks for a dev database; this one asks first and
// contacts nothing for a run it will refuse, so an unreachable --url with a SQL
// --to is refused for the dev database here and for the connection there. Both
// exit 1.
//
// [applyWithoutDevURLEnvVar] lifts the refusal for a schema file. A migration
// directory still has to be replayed on a dev database, so under the variable
// it keeps [atlassource.Set.EnsureDevDatabase]'s sentence, which says why.
func ensureAtlasSchemaApplyDevURL(
	ctx context.Context,
	opts atlasSchemaApplyOptions,
	projectEnv atlassource.ProjectEnv,
) error {
	// Resolved before the --dev-url shortcut, so a run that supplies a dev
	// database still refuses a malformed value. That is the whole of a healthy
	// pipeline: the variable exists for the runs that have no dev database, and
	// validating it only there would let a typo survive every other run.
	// See stokaro/ptah#1334.
	allowed, err := atlasApplyWithoutDevURLAllowed()
	if err != nil {
		return err
	}
	if strings.TrimSpace(opts.devURL) != "" {
		return nil
	}
	set, err := atlassource.ClassifySet("--to", opts.toURLs, projectEnv, dbschema.NativeSources(ctx))
	if err != nil || set.Kind == atlassource.KindDatabase || len(set.Sources) == 0 ||
		set.DeclarativeLocalFiles() {
		// A classification error was already refused by
		// validateAtlasSchemaApplyOptions with its own diagnostic; nothing here
		// can improve on it.
		return nil //nolint:nilerr // the caller already refused on this error
	}
	if !allowed {
		return atlasEmptyDevURLError(set)
	}
	return set.EnsureDevDatabase(opts.devURL)
}

// atlasApplyWithoutDevURL is the declaration of the variable, made once, on the
// verb that owns it. See [ptah.run/internal/envbool].
// It is [ptah.run/internal/envbool.Gated]: applying with no dev database
// is behavior the pinned binary does not offer on this verb.
var atlasApplyWithoutDevURL = envbool.New(applyWithoutDevURLEnvVar, false, envbool.Gated)

// atlasApplyWithoutDevURLAllowed reports whether a non-database desired state
// may be applied with no dev database. Unset keeps the refusal and a valid false
// spelling keeps it too; an empty or unparsable value is a configuration error
// (stokaro/ptah#1334).
func atlasApplyWithoutDevURLAllowed() (bool, error) {
	return atlasApplyWithoutDevURL.Resolve()
}

// atlasPlannedChangesHeader opens the plan `schema apply` writes before it
// asks, and on --dry-run. It is the pinned community binary v1.3.0's line,
// measured on PostgreSQL 18 and SQLite; native `ptah schema apply` writes its
// own heading.
const atlasPlannedChangesHeader = "-- Planned Changes:"

func printAtlasSchemaApplyPlan(out io.Writer, sqlText string) {
	fmt.Fprintln(out, atlasPlannedChangesHeader)
	fmt.Fprintln(out, strings.TrimSpace(sqlText))
}

// errAtlasSchemaApplyInteractiveFormat is the pinned community binary v1.3.0's
// refusal of a --format run that would prompt, word for word. Measured on
// PostgreSQL 18 and SQLite, it exits 1 with this error before it connects or
// parses the template. The same refusal covers the hidden --log spelling.
var errAtlasSchemaApplyInteractiveFormat = errors.New("--log and --format can only be used with --dry-run or --auto-approve")

// validateAtlasSchemaApplyFormat refuses a --format the run cannot render,
// before any source is read or database opened, on both the saved-plan path
// and the planning one.
//
// It resolves [atlasreport.TemplateExtensionsEnvVar] first and on every run,
// since the variable changes which templates render: a malformed value fails
// a run with no --format too. It then refuses a --format run that would
// prompt, as the community binary does, unless the variable is on, when the
// report is written above the prompt with its changes still Pending. Last it
// parses the template.
func validateAtlasSchemaApplyFormat(opts atlasSchemaApplyOptions) error {
	extended, err := atlasreport.ResolveTemplateExtensions()
	if err != nil {
		return err
	}
	if !opts.formatOutput {
		return nil
	}
	if !opts.dryRun && !opts.autoApprove && !extended {
		return errAtlasSchemaApplyInteractiveFormat
	}
	if strings.TrimSpace(opts.format) == "" {
		return errors.New("--format must not be empty")
	}
	return atlasreport.ValidateSchemaApplyTemplate(opts.format)
}

func atlasApplyDocument(opts atlasSchemaApplyOptions, driver string, statements, comments []string, explaining []int) atlasreport.SchemaApply {
	if opts.edit {
		// An edit can change the statements, so the comments of the plan no
		// longer name them.
		comments, explaining = nil, nil
	}
	return atlasreport.NewSchemaApply(atlasreport.SchemaApplyOptions{
		Driver:          driver,
		URL:             opts.url,
		DryRun:          opts.dryRun || !opts.autoApprove,
		Statements:      statements,
		Comments:        comments,
		ExplainingLines: explaining,
	})
}
func renderAtlasApplyDocument(format string, report atlasreport.SchemaApply) (string, error) {
	var out bytes.Buffer
	if err := atlasreport.WriteSchemaApply(&out, format, report); err != nil {
		return "", err
	}
	return out.String(), nil
}

// acquireAtlasSchemaApplyLock takes the schema apply lock the request selects,
// or takes nothing at all when --skip-lock asked for no lock.
//
// A skipped acquisition returns a nil lock rather than a held no-op one, so
// the difference between "this dialect cannot lock" and "the caller declined
// to lock" stays visible to everything downstream: a nil lock reports no name
// and releases as a no-op.
func acquireAtlasSchemaApplyLock(
	cmd *cobra.Command,
	conn *dbschema.DatabaseConnection,
	request atlasLockRequest,
	timeout time.Duration,
) (*atlasschema.ApplyLock, error) {
	if request.Skip {
		return nil, nil
	}
	return atlasschema.AcquireApplyLock(cmd.Context(), conn, request.Name, timeout)
}

// runUnderAtlasSchemaApplyLock runs the part of an apply the lock serializes
// through [atlasschema.ApplyLock.Run], so that part stops when the lock is lost
// and the loss is the command's error. body returns what the command prints
// once it succeeded, which waits for the lock's verdict: an apply that lost its
// lock does not report success.
//
// While body runs, the command's context is the one that ends with the lock,
// so every step that reads cmd.Context() stops with it. It is restored before
// the error is printed, so a step the loss canceled reads as the loss rather
// than as an interrupt the operator sent.
func runUnderAtlasSchemaApplyLock(
	cmd *cobra.Command,
	run func(context.Context, func(context.Context) error) error,
	body func(*atlasApplyProgress) (string, error),
) error {
	parent := cmd.Context()
	var done string
	var bodyErr error
	var progress atlasApplyProgress
	err := run(parent, func(ctx context.Context) error {
		cmd.SetContext(ctx)
		defer cmd.SetContext(parent)
		done, bodyErr = body(&progress)
		return bodyErr
	})
	// Settlement can replace a successful result or a SQL error with a lock
	// loss. Only the original execution result establishes the applied prefix.
	if progress.publish != nil {
		if writeErr := progress.publish(bodyErr, err); writeErr != nil {
			err = errors.Join(err, writeErr)
		}
	}
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if done != "" {
		fmt.Fprintln(cmd.OutOrStdout(), done)
	}
	return nil
}

// releaseAtlasSchemaApplyLock releases the schema apply lock on every exit
// path. Release runs on its own bounded background context, so it also works
// when the command context has already been canceled.
func releaseAtlasSchemaApplyLock(cmd *cobra.Command, lock *atlasschema.ApplyLock) {
	if err := lock.Release(); err != nil {
		fmt.Fprintf(cmd.ErrOrStderr(), "warning: failed to release schema apply lock: %v\n", err)
	}
}

// noteAtlasSchemaApplyLockUnsupported surfaces the capability decision for
// dialects without advisory-lock semantics: an explicitly requested
// --lock-timeout or --lock-name is ignored and the apply proceeds without a
// database lock. The note goes to stderr so --format output on stdout stays
// machine-clean.
//
// --lock-name gets its own wording because the two flags fail differently: an
// ignored timeout only means "no wait", while an ignored name means the run is
// not coordinating with whatever else holds that name. The name printed is
// read back from the acquired lock, so it is the name the machinery resolved
// rather than the flag string.
//
// --skip-lock produces no note in either wording. It leaves a nil lock behind,
// and a caller who asked for no lock does not need to be told the dialect has
// none.
func noteAtlasSchemaApplyLockUnsupported(
	cmd *cobra.Command,
	lockOpts atlasLockOptions,
	lock *atlasschema.ApplyLock,
	dialect string,
) {
	if lock == nil || lock.Supported() {
		return
	}
	if strings.TrimSpace(lockOpts.name) != "" {
		fmt.Fprintf(cmd.ErrOrStderr(),
			"note: schema apply locking is not supported for dialect %q; the advisory lock %q is not acquired and the apply proceeds without a database lock\n",
			dialect, lock.Name())
		return
	}
	// --lock-timeout always holds a value, its default included, so only a
	// value the operator passed asks for a lock.
	if !cmd.Flags().Changed("lock-timeout") {
		return
	}
	fmt.Fprintf(cmd.ErrOrStderr(),
		"note: schema apply locking is not supported for dialect %q; --lock-timeout is ignored and the apply proceeds without a database lock\n",
		dialect)
}

func promptAtlasSchemaApplyConfirmation(prompt io.Writer, input io.Reader) (bool, error) {
	fmt.Fprint(prompt, "Apply these schema changes? Type 'YES' to confirm: ")
	var confirmation string
	if _, err := fmt.Fscan(input, &confirmation); err != nil {
		return false, fmt.Errorf("read schema apply confirmation: %w", err)
	}
	if confirmation != "YES" {
		fmt.Fprintln(prompt, "Schema apply canceled.")
		return false, nil
	}
	fmt.Fprintln(prompt)
	return true, nil
}

// printAtlasApplyPreview prints the plan as the command shows it: each statement
// under the comment that names its change. An edit can change the statements, so an
// edited plan shows what the editor returned.
func printAtlasApplyPreview(out io.Writer, plan atlasschema.ApplyRuntimePlan, opts atlasSchemaApplyOptions, sqlText string) error {
	if opts.edit {
		printAtlasSchemaApplyPlan(out, sqlText)
		return nil
	}
	named, err := plan.NamedSQL()
	if err != nil {
		return err
	}
	printAtlasSchemaApplyPlan(out, named)
	return nil
}

// atlasApplySQL refuses native operations before exposing a SQL editing buffer.
func atlasApplySQL(ctx context.Context, plan atlasschema.ApplyRuntimePlan, opts atlasSchemaApplyOptions, session catalog.ServerInfo) (string, []string, error) {
	sqlText, err := plan.SQL()
	if err != nil {
		return "", nil, err
	}
	statements, err := plan.Statements()
	if err != nil {
		return "", nil, err
	}
	if opts.edit {
		sqlText, err = editAtlasSchemaApplySQL(ctx, sqlText)
		if err != nil {
			return "", nil, err
		}
		statements = atlasschema.SplitApplyStatements(sqlText, session)
		if len(statements) == 0 {
			return "", nil, fmt.Errorf("the edited plan contains no SQL statement. Nothing was applied")
		}
	}
	return sqlText, statements, nil
}

// nothingPlannedMessage is what schema apply and schema plan say when no
// statement was planned. A plan that holds notes does not report the schema synced: a note
// is what the planner writes about a difference it plans no statement for,
// such as a generated column whose expression the target cannot change, so
// the schema did not converge. The community binary has no such plan;
// reporting it synced would hide the difference behind its own warning.
func nothingPlannedMessage(notes int) string {
	if notes > 0 {
		return "No statements planned, but the plan holds the notes above, so the schema is not synced"
	}
	return "Schema is synced, no changes to be made"
}

func (p *atlasApplyProgress) noChanges(
	cmd *cobra.Command,
	opts atlasSchemaApplyOptions,
	conn *dbschema.DatabaseConnection,
	txMode migrator.MigrationTxMode,
	plan atlasschema.ApplyRuntimePlan,
) (string, error) {
	atlasschema.WriteUnitReports(cmd.ErrOrStderr(), nil, plan.Annotations())
	if opts.formatOutput {
		report := atlasApplyDocument(opts, conn.Info().Dialect, nil, nil, nil)
		_, err := p.prepareOutput(cmd.OutOrStdout(), opts, report, txMode, conn)
		return "", err
	}
	if undecided := plan.Undecided(); !undecided.Empty() {
		return "No changes planned, but " + undecidednote.Summary(undecided), nil
	}
	return nothingPlannedMessage(len(plan.Annotations())), nil
}
