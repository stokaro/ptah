package atlas

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/planext"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/envbool"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/sqlschema"
)

type atlasSchemaDiffOptions struct {
	fromURLs []string
	toURLs   []string
	devURL   string
	schemas  []string
	include  []string
	exclude  []string
	format   string
	policy   atlascompatpolicy.Policy

	// excludeSources names the project file for the exclude selectors the
	// env supplied; see [effectiveAtlasExclude].
	excludeSources atlasfilter.ExcludeSources
	// includeSource names the project list behind include when the env supplied
	// it, and is empty when --include did; see [effectiveAtlasInclude].
	includeSource string
}

func newAtlasSchemaDiffCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	opts := atlasSchemaDiffOptions{policy: policy}
	long := `Atlas OSS ` + "`atlas schema diff`" + ` command path.

Calculates SQL statements that migrate the --from schema state to the --to
schema state. Each side accepts local file:// schema files with .hcl, .yaml,
.yml, .sql, or .dbml extensions, one directly connectable database URL whose live
schema is introspected, one migration directory (a file:// directory containing
atlas.sum) replayed on the required --dev-url dev database, or one
env://<attribute> reference (src, schema.src, url, dev, migration.dir) resolved
through the evaluated atlas.hcl env. All URLs of one flag must be one source
kind. A side that is a schema file, a schema directory or a migration
directory requires --dev-url, and the run is refused without one before any
database is contacted; two database URLs need none. The SQL dialect is pinned
by --dev-url first, then by --from and --to database URLs. Unsupported
schemes such as atlas:// fail during validation. When --env is set, the
selected atlas.hcl env can provide schema.src, dev, exclude, schema.mode,
format.schema.diff, and supported diff policy values. --schema and --include
positively select what both comparison sides see: --schema names define the
schema universe, --include selectors pick top-level resources inside it, and
--exclude plus env.schema.mode subtract from the result. A selected object
that depends on an unselected object refuses the diff with an explicit
diagnostic. An --include selection that matches nothing on either side leaves
no plan to compare and is refused instead of reporting a synced schema to a CI
check.`
	if !policy.IsStrictCE() {
		long += `

--export renders the diff through the exporter the selected atlas.hcl env
names, so a project can shape the report without a hosted service. Without a
project config, or with an env that declares no exporter, it is refused rather
than falling back to the ordinary output: a run that asked for the exporter and
silently got something else would read as the exporter having run.

-w/--web writes an ERD of the compared schemas as one self-contained HTML file
and opens it. The diagram draws the end state plus the tables that leave it,
marking each table added, changed or removed. Nothing is published and nothing
is fetched. The path is printed on stderr, so the diff on stdout is unchanged,
and a run that cannot open a browser still writes the file and exits 0. Set
PTAH_SKIP_BROWSER_OPEN to write the file without opening it.

Set ` + "`PTAH_ATLAS_DIFF_WITHOUT_DEV_URL=1`" + ` to compare a schema file with a
database without a dev database, reading the file as written, which native
` + "`ptah schema diff`" + ` does and the binary this surface stands in for
refuses.`
	}
	cmd := &cobra.Command{
		Use:   "diff",
		Short: "Diff desired schema against another schema",
		Long:  long,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if policy.IsStrictCE() && cmd.Flags().Changed("include") {
				return failAtlasStrictCompatGate(cmd, "ptah-compat schema diff --include")
			}
			return runAtlasSchemaDiff(cmd, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringArrayVarP(&opts.fromURLs, atlasFromFlagName, atlasFromFlagShorthand, nil, "Current schema state URL")
	flags.StringArrayVar(&opts.toURLs, "to", nil, "Desired schema state URL")
	flags.StringVar(&opts.devURL, "dev-url", "", "Dev database URL used to choose the SQL dialect, replay migration directories, "+
		"materialize a --from schema file compared with a database or directory, and place the unqualified names of two schema files")
	flags.StringArrayVar(&opts.exclude, "exclude", nil, "Schema objects to exclude from diffing")
	flags.StringVar(&opts.format, "format", "", "Atlas Go template output format")
	registerAtlasSchemaFlag(flags, &opts.schemas, "Schemas to diff when a database URL is used", policy)
	flags.StringArrayVar(&opts.include, "include", nil, "Schema objects to include in diffing")
	if !policy.IsStrictCE() {
		registerAtlasUIFlag(cmd, atlasSchemaExportFlag())
		// The twin of `schema inspect --web`, left unregistered while that one
		// was the only member of its batch. A flag on one verb and not its twin
		// is the inconsistency stokaro/ptah#1620 flagged and deferred, and the
		// verdict and the source are the same for both: Atlas's CLI reference
		// documents it, the pinned community binary does not register it, and
		// Ptah renders the diagram locally but opens no viewer.
		registerAtlasUIFlag(cmd, atlasSchemaWebFlag())
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgsHint("name the states with --from and --to"))
	return cmd
}

func runAtlasSchemaDiff(cmd *cobra.Command, opts atlasSchemaDiffOptions) error {
	// Before the first early return, so a malformed value fails every diff.
	requests, err := resolveAtlasPlanningRequests()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// Resolved before any config or database work, as on `schema inspect`, so a
	// malformed suppression is refused on every diff rather than on the ones
	// that ask for the diagram.
	web, skipOpen, err := atlasWebRequest(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// Only a side that is a migration directory replays; the declaration is
	// resolved on every diff so a malformed value cannot wait for one.
	devServerDisposable, err := devdocker.DisposableServerDeclared()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := dbcli.TrustReplaySQLDeclared(cmd); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// Resolved on every diff, before the dev database is settled, so a
	// malformed value is refused on the runs that supply one too.
	withoutDevURL, err := atlasDiffWithoutDevURL.Resolve()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := validateAtlasSchemaDiffSQLiteToggle(opts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	formatConfigured := cmd.Flags().Changed("format")
	policy := atlasschema.DiffPolicy{}
	projectCfg, loaded, err := loadAtlasProjectConfigForCommand(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if loaded {
		opts.toURLs = effectiveStringArray(cmd, "to", opts.toURLs, projectCfg.SchemaSources)
		opts.devURL = dbcli.EffectiveString(
			cmd,
			"dev-url",
			opts.devURL,
			projectCfg.StringValue(projectconfig.StringDevURL),
		)
		opts.exclude, opts.excludeSources = effectiveAtlasExclude(cmd, opts.exclude, projectCfg)
		opts.include, opts.includeSource, err = effectiveAtlasInclude(cmd, opts.include, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		schemas, err := effectiveAtlasSchemas(cmd, opts.schemas, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		opts.schemas = schemas
		formatValue := projectCfg.StringValue(projectconfig.StringFormatSchemaDiff)
		opts.format = dbcli.EffectiveString(cmd, "format", opts.format, formatValue)
		formatConfigured = formatConfigured || formatValue.Present
		policy, err = atlasDiffPolicy(projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	policy = requests.applyTo(policy)
	// An exporter is a named format, so selecting one is choosing the template
	// this run renders through (stokaro/ptah#1620).
	exported, exportSelected, err := resolveAtlasExporter(cmd, atlasExportProject{config: projectCfg, loaded: loaded})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if exportSelected {
		opts.format = exported
		formatConfigured = true
	}
	if err := validateAtlasSchemaDiffSQLiteToggle(opts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// projectToURLs is the desired-state URL list this run took from the
	// project's schema sources, and stays nil when --to supplied it. See
	// [atlasProjectSourceURLs].
	var projectToURLs []string
	if loaded && !cmd.Flags().Changed("to") && len(projectCfg.SchemaSources) > 0 &&
		atlasExpandedDesiredState(projectCfg) == "" {
		opts.toURLs, err = atlasProjectConfigSchemaURLs(cmd, opts.toURLs)
		if err != nil {
			return cmdutil.Fail(cmd, fmt.Errorf("atlas.hcl schema.src: %w", err))
		}
		projectToURLs = opts.toURLs
	}
	if loaded && !cmd.Flags().Changed("to") && atlasExpandedDesiredState(projectCfg) != "" {
		opts.toURLs = []string{"env://src"}
	}
	if formatConfigured && strings.TrimSpace(opts.format) == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--format must not be empty"))
	}
	format := atlasreport.NormalizeSchemaDiffFormat(opts.format)
	if err := atlasreport.ValidateSchemaDiffTemplate(format); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	projectEnv := atlassource.ProjectEnv{}
	if loaded {
		projectEnv, err = atlasSourceProjectEnv(cmd, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
		projectEnv.ProjectSourceURLs = atlasProjectSourceURLs("--to", projectToURLs)
	}
	runtime, err := atlasRuntime(cmd.Context(), append(slices.Clone(opts.fromURLs), opts.toURLs...), opts.devURL)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := validateAtlasSchemaDiffOptions(cmd.Context(), opts, projectEnv, withoutDevURL, runtime.Selections()); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	schemaVars, err := atlasVarFlagValues(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	// DiffReportingChanges rather than Diff: Diff is the same call with the
	// structured comparison discarded, and that comparison is what says which
	// tables the diagram marks.
	report, changes, err := atlasschema.DiffReportingChanges(cmd.Context(), atlasschema.DiffOptions{
		Runtime:        runtime,
		ChangeComments: true,
		// The pinned community binary plans from the desired schema as the
		// dev database holds it, so a CHECK it adds reads as that server
		// prints it.
		DevCheckSpelling: true,
		Shape:            planext.StatementShapeCatalog,
		FromURLs:         opts.fromURLs,
		ToURLs:           opts.toURLs,
		DevURL:           opts.devURL,
		Exclude:          opts.exclude,
		ExcludeSources:   opts.excludeSources,
		Schemas:          opts.schemas,
		Include:          opts.include,
		IncludeSource:    opts.includeSource,
		Policy:           policy,
		ProjectEnv:       projectEnv,
		Diagnostics:      cmd.ErrOrStderr(),

		DevServerDisposable:       devServerDisposable,
		IgnoreUnknownHCLNames:     opts.policy.IgnoreUnknownHCLNames(),
		SQLTypeNames:              sqlschema.EngineTypeNames,
		UnrequestedSchemas:        atlasUnrequestedSchemas(opts.policy),
		OmitNullBackfill:          !opts.policy.FillsNullRowsWithDefault(),
		ValidateSchema:            opts.policy.ValidateDesiredSchema,
		ValidateInspectedSchema:   opts.policy.ValidateInspectedSchema,
		ValidateLiveObject:        atlasLiveSchemaObjectValidator(opts.policy),
		ValidateMigrationSource:   opts.policy.MigrationSourceValidator(opts.devURL),
		ValidateLocalSchemaSource: opts.policy.ValidateLocalSchemaSource,
		Vars:                      schemaVars,
		CheckDevDatabase:          atlasDiffDevCheck(opts.devURL),
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if web {
		drawn, marks := atlasDiffERD(report, changes)
		if err := writeAtlasSchemaERD(cmd, atlasSchemaERD{
			schema:   drawn,
			title:    "Schema diff",
			source:   atlasSchemaERDSource(firstNonEmpty(opts.toURLs)),
			changes:  marks,
			skipOpen: skipOpen,
		}); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	if err := atlasreport.WriteSchemaDiff(cmd.Context(), cmd.OutOrStdout(), format, report, runtime.Codecs()); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	return nil
}

func validateAtlasSchemaDiffSQLiteToggle(opts atlasSchemaDiffOptions) error {
	// --dev-url owns the comparison dialect when present. Preserve errors from
	// invalid URLs for the Atlas-compatible validation path below.
	if strings.TrimSpace(opts.devURL) != "" {
		if dialect, err := atlasurl.DialectFromURL(opts.devURL); err == nil {
			return sqlitevirtual.ValidateToggle(dialect)
		}
		return nil
	}
	for _, rawURL := range append(append(make([]string, 0), opts.fromURLs...), opts.toURLs...) {
		if dialect, err := atlasurl.DialectFromURL(rawURL); err == nil && dialect != "" {
			return sqlitevirtual.ValidateToggle(dialect)
		}
	}
	return nil
}

func validateAtlasSchemaDiffOptions(
	ctx context.Context,
	opts atlasSchemaDiffOptions,
	projectEnv atlassource.ProjectEnv,
	withoutDevURL bool,
	selections selectext.Set,
) error {
	if len(opts.fromURLs) == 0 {
		return fmt.Errorf("--from is required")
	}
	if len(opts.toURLs) == 0 {
		return fmt.Errorf("--to is required")
	}
	// A `--dev-url` naming no driver is refused before the sources are
	// classified, which is where the pinned community binary v1.3.0 refuses it:
	// measured on 2026-08-13, this verb answers `sql/sqlclient: unknown driver
	// "notadriver"` for both database and local-file sources, so unlike `schema
	// inspect` the check is not scoped to what the sources turned out to be. An
	// empty value is left to [atlassource.Set.EnsureDevDatabase] below, whose
	// own refusal is scoped to the sources that need a dev database -- both
	// binaries exit 0 on two database sources with no `--dev-url` at all.
	if err := atlasDevURLDriverDiagnostic(ctx, opts.devURL); err != nil {
		return err
	}
	// Malformed or unsupported --include selectors fail before any database
	// is contacted.
	if err := atlasfilter.ValidateIncludeSelectors(opts.include, selections); err != nil {
		return atlasIncludeError(opts.includeSource, err)
	}
	// Classification rejects unsupported schemes and source conflicts, and a
	// side that needs a dev database is refused without one, before any
	// database is contacted. --from is validated first, then --to, so the
	// first side that needs one names the refusal.
	devRule := atlasDiffDevURLRule{devURL: opts.devURL, withoutDevURL: withoutDevURL}
	fromSet, err := atlassource.ClassifySet("--from", opts.fromURLs, projectEnv, dbschema.NativeSources(ctx))
	if err != nil {
		return err
	}
	if err := devRule.ensure(fromSet); err != nil {
		return err
	}
	toSet, err := atlassource.ClassifySet("--to", opts.toURLs, projectEnv, dbschema.NativeSources(ctx))
	if err != nil {
		return err
	}
	return devRule.ensure(toSet)
}

// diffWithoutDevURLEnvVar allows comparing a local schema file with a database
// when no dev database is given.
//
// The default refuses it, because the pinned community binary v1.3.0 refuses
// it: measured on 2026-09-26, `schema diff` exits 1 with no --dev-url whenever
// either side is a schema file, a schema directory or a migration directory.
// Without the refusal this binary compares a file with a database and exits 0
// (stokaro/ptah#3676). Native `ptah schema diff` compares the two without a dev
// database by design -- the file is read as written -- and the capability is
// not deleted with the default, per AGENTS.md: compatibility never removes a
// capability. It is an environment variable rather than a flag because the
// conformance cli-surface tier asserts flag parity.
//
// It lifts the refusal and nothing else. Two schema files alone still need
// --dev-url to choose a dialect, and a migration directory still needs a dev
// database to be replayed on; both keep their own diagnostics.
const diffWithoutDevURLEnvVar = "PTAH_ATLAS_DIFF_WITHOUT_DEV_URL"

// atlasDiffWithoutDevURL is the declaration of the variable, made once, on the
// verb that owns it. See [ptah.run/internal/envbool].
// It is [ptah.run/internal/envbool.Gated]: diffing a schema file with no dev
// database is behavior the pinned binary does not offer.
var atlasDiffWithoutDevURL = envbool.New(diffWithoutDevURLEnvVar, false, envbool.Gated)

// atlasDiffDevURLRule is the dev-database requirement one `schema diff` run
// applies to each of its sides: the merged --dev-url, and the resolved
// [diffWithoutDevURLEnvVar].
type atlasDiffDevURLRule struct {
	devURL        string
	withoutDevURL bool
}

// ensure refuses one comparison side that needs a dev database when --dev-url
// is absent or empty, in the pinned binary's words.
//
// A local schema file and a migration directory need one; a database does not,
// and two database sides diff with no dev database on both binaries. The
// sentence depends on the side's format, so the side refused first decides it:
// `--from file://schema.sql --to file://schema.hcl` prints the linked SQL
// sentence and the reverse prints the bare one, as measured.
//
// An atlas.hcl external schema program or remote schema is left alone: the
// pinned binary refuses both data sources outright, as not supported by its
// edition, so it has no dev-database answer to match for them.
//
// The pinned binary reads the whole --from side, connecting to a database
// --from, before it refuses a --to file. This check runs before anything is
// opened, so an unreachable --from database with a --to file is refused for
// the dev database rather than the connection. A missing file and a directory
// holding both formats, or neither, are refused for the dev database too, where
// that binary names the file first. Every one of these exits 1 on both.
func (r atlasDiffDevURLRule) ensure(set atlassource.Set) error {
	if strings.TrimSpace(r.devURL) != "" {
		return nil
	}
	switch set.Kind {
	case atlassource.KindLocalFile:
		if r.withoutDevURL {
			return nil
		}
		return atlasEmptyDevURLError(set)
	case atlassource.KindMigrationDir:
		if r.withoutDevURL {
			return set.EnsureDevDatabase(r.devURL)
		}
		return atlasEmptyDevURLError(set)
	default:
		return nil
	}
}

func ensureLocalSchemaURLs(flag string, urls []string) error {
	for _, rawURL := range urls {
		if _, err := schemafile.LocalFilePath(rawURL); err != nil {
			return fmt.Errorf("%s %q: %w", flag, dburldisplay.Format(rawURL), err)
		}
	}
	return nil
}
