package atlas

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/config/projectconfig"
	"ptah.run/internal/atlascompatpolicy"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlashclrender"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/sqlschema"
)

type atlasSchemaInspectOptions struct {
	url     string
	devURL  string
	schemas []string
	include []string
	exclude []string
	format  string
	output  string
	policy  atlascompatpolicy.Policy

	// excludeSources names the project file for the exclude selectors the
	// env supplied; see [effectiveAtlasExclude].
	excludeSources atlasfilter.ExcludeSources
	// includeSource names the project list behind include when the env supplied
	// it, and is empty when --include did; see [effectiveAtlasInclude].
	includeSource string
}

func newAtlasSchemaInspectCommand(policy atlascompatpolicy.Policy) *cobra.Command {
	opts := atlasSchemaInspectOptions{policy: policy}
	cmd := &cobra.Command{
		Use:   "inspect",
		Short: "Inspect a database schema",
		Long: `Atlas OSS ` + "`atlas schema inspect`" + ` command path.

Inspects the --url source and writes Atlas-compatible schema output to stdout
without Ptah status banners. The source is a live database URL, a local schema
file (.hcl, .yaml, .yml, .sql, or .dbml), a migration directory, or an env://
reference into the evaluated atlas.hcl environment. Non-database sources
require --dev-url: the dev database is reset, the source is materialized on
it, and the result is introspected, mirroring Atlas dev-database
normalization.

On PostgreSQL, HCL output omits an ` + "`extension`" + `, ` + "`sequence`" + ` or
` + "`policy`" + ` block that nothing else in the document depends on: Atlas CE
refuses a whole schema file that declares any one of them, so emitting one
would make the output unreadable to the tool this binary stands in for. A block
something still NEEDS — a sequence behind a column default, an extension
supplying a column's type — is kept, because a document that references an
object it did not declare is readable by nobody. For an extension the test is
what the catalog says it supplies, not its name: ` + "`isn`" + ` supplies the
type ` + "`isbn`" + `. Every decision is reported on standard error. Set
` + "`PTAH_ATLAS_INSPECT_ALL_BLOCKS=1`" + ` to emit every block Ptah models on
this surface. SQL output keeps them all, and native
` + "`ptah schema inspect`" + ` omits nothing.

The default output is HCL. Use --format '{{ hcl . }}' for explicit rendered
HCL, --format '{{ sql . }}' for rendered SQL, and --format '{{ json . }}' for
rendered JSON. Atlas CE treats the bare values --format hcl, --format sql, and
--format json as literal text; surrounding whitespace preserves those template
bodies byte for byte. Custom Go templates use the same --format flag.
Split/write exports support the documented
Atlas split strategies — per object (default),
` + "`split \"schema\"`" + `,
and ` + "`split \"type\"`" + ` with an optional file extension — through
` + "`{{ hcl . | split | write \"dir\" }}`" + ` and
` + "`{{ sql . | split | write \"dir\" }}`" + `. The OSS --exclude filter
supports resource selectors plus the documented ` + "`[type=extension].version`" + `
field selector; unsupported selector forms fail before any database is
contacted.

--include positively selects which top-level resources the inspected output
keeps, using the same selectors as ` + "`schema apply`" + ` and
` + "`schema diff`" + `: --schema names the schema universe, --include picks
resources inside it, and --exclude subtracts from the result. Child resources
(columns, indexes, constraints, triggers, policies, grants) ride along with
their parent and cannot be selected on their own; the
` + "`[type=column]`" + ` spelling is refused before the database is
contacted. A positional spelling such as ` + "`table.column`" + ` is not
refused on its shape, because it is indistinguishable from a table literally
named that; it is carried to the selection, where an identifier holding a dot
can also be named as ` + "`main.\"my.table\"`" + ` or
` + "`a\\.b\\.c`" + `. An --include selection that matches nothing renders no
objects and keeps exit status 0 — inspection is read-only, and an empty
description of an empty selection is a legitimate answer — but it reports the
empty selection on standard error. A selection that keeps an object whose
dependency it dropped is refused rather than rendered, so inspected output
never references an object it omitted. The flag is absent from Atlas CE, which rejects it as an
unknown flag on this command.

-o/--output writes the rendered schema to a file instead of stdout. The file is
staged beside its destination and published atomically, so a reader either sees
the previous contents or the complete new document, never a partial one. Nothing
is written to stdout on the --output path.

-w/--web writes the schema ERD as one self-contained HTML file and opens it.
Nothing is published and nothing is fetched: the file is on this machine, the
browser opens that file, and the schema does not leave the host. The path is
printed on stderr, so the inspected schema on stdout is unchanged. A run that
cannot open a browser -- a continuous integration job, a session with no
display -- writes the file, says why it opened nothing, and exits 0. Set
PTAH_SKIP_BROWSER_OPEN to write the file without opening it.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runAtlasSchemaInspect(cmd, opts)
		},
	}
	if policy.IsStrictCE() {
		cmd.Long = strictAtlasSchemaInspectLong()
	}
	flags := cmd.Flags()
	flags.StringVarP(&opts.url, "url", "u", "", "Database URL, schema file, migration directory, or env:// reference to inspect")
	flags.StringVar(&opts.devURL, "dev-url", "", "Dev database URL used to evaluate non-database inspection sources")
	registerAtlasSchemaFlag(flags, &opts.schemas, "Schema to inspect", policy)
	flags.StringArrayVar(&opts.exclude, "exclude", nil, "Schema objects to exclude from inspection")
	registerAtlasFormat(cmd, &opts.format, "Output Go template: exact hcl/sql/json and whitespace-wrapped variants are literal text")
	if !policy.IsStrictCE() {
		flags.StringArrayVar(&opts.include, "include", nil, "Schema objects to include in inspection")
		flags.StringVarP(&opts.output, "output", "o", "", "Write the inspected schema to this file instead of stdout")
		registerAtlasUIFlag(cmd, atlasSchemaWebFlag())
		// The twin of `schema diff --export`, and it was left unregistered
		// while that one was a waiver. Both are implemented now, so both are
		// registered: a flag on one verb and not its twin is the inconsistency
		// the earlier batch flagged and deferred (stokaro/ptah#1620).
		registerAtlasUIFlag(cmd, atlasSchemaExportFlag())
	}
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgsHint("name the database with -u/--url"))
	return cmd
}

func strictAtlasSchemaInspectLong() string {
	return `Atlas OSS ` + "`atlas schema inspect`" + ` command path.

Inspects the --url source and writes Atlas-compatible schema output to stdout
without Ptah status banners. The source is a live database URL, a local schema
file, a migration directory, or an env:// reference. Non-database sources
require --dev-url and are validated before that dev database is reset.

The default output is HCL. Atlas CE treats the bare values --format hcl,
--format sql, and --format json as literal text. Rendered SQL and JSON remain
available through explicit ` + "`{{ sql . }}`" + ` and ` + "`{{ json . }}`" + ` templates.
Strict compatibility refuses the Pro-only hcl, split, and write helpers before
source or database work. The default ptah-compat policy retains all three.`
}

//nolint:gocognit,gocyclo // Format selection and source cleanup share the inspection lifetime.
func runAtlasSchemaInspect(cmd *cobra.Command, opts atlasSchemaInspectOptions) error {
	// Resolved before any config or database work, so a malformed value is a
	// configuration error on every inspect rather than on the ones that reach
	// the artifact step. See AGENTS.md, "resolve the variables a command owns
	// before its early returns".
	web, skipOpen, err := atlasWebRequest(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// The variable this verb owns is resolved here, before the project file is
	// read and before anything is connected to, so a malformed value is refused
	// on every inspect rather than on the ones whose schema happens to contain a
	// block the default would omit. See stokaro/ptah#1334.
	omitRefusedBlocks, err := atlasInspectOmitsRefusedBlocks()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// Resolved beside it, for the same reason: only an inspect of a migration
	// directory replays, and a malformed declaration must fail the others too.
	devServerDisposable, err := devdocker.DisposableServerDeclared()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := dbcli.TrustReplaySQLDeclared(cmd); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	formatConfigured := cmd.Flags().Changed("format")
	projectCfg, loaded, err := loadAtlasProjectConfigForCommand(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	projectEnv := atlassource.ProjectEnv{}
	if loaded {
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
		formatValue := projectCfg.StringValue(projectconfig.StringFormatSchemaInspect)
		opts.format = dbcli.EffectiveString(cmd, "format", opts.format, formatValue)
		formatConfigured = formatConfigured || formatValue.Present
		projectEnv, err = atlasSourceProjectEnv(cmd, projectCfg)
		if err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	exported, exportSelected, err := resolveAtlasExporter(cmd, atlasExportProject{config: projectCfg, loaded: loaded})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if exportSelected {
		opts.format = exported
		formatConfigured = true
	}
	if formatConfigured && strings.TrimSpace(opts.format) == "" {
		return cmdutil.Fail(cmd, fmt.Errorf("--format must not be empty"))
	}
	opts.format, err = atlasSchemaInspectCompatibilityFormat(opts.format)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	normalizedFormat, err := atlasschema.NormalizeInspectFormat(opts.format)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := atlasreport.ValidateCompatSchemaInspectTemplate(normalizedFormat); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := opts.policy.ValidateSchemaInspectFormat(normalizedFormat); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := validateAtlasSchemaInspectOptions(cmd, opts); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	schemaVars, err := atlasVarFlagValues(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	runtime, err := atlasRuntime(cmd.Context(), []string{opts.url}, opts.devURL)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// A selector of the env's list is refused naming the project file, before
	// the source is read.
	if opts.includeSource != "" {
		if err := atlasfilter.ValidateIncludeSelectors(opts.include, runtime.Selections()); err != nil {
			return cmdutil.Fail(cmd, atlasIncludeError(opts.includeSource, err))
		}
	}
	rendered, err := atlasschema.InspectSource(cmd.Context(), atlasschema.InspectSourceOptions{
		Runtime:        runtime,
		URLs:           []string{opts.url},
		DevURL:         opts.devURL,
		Schemas:        opts.schemas,
		Include:        opts.include,
		IncludeSource:  opts.includeSource,
		Exclude:        opts.exclude,
		ExcludeSources: opts.excludeSources,
		Format:         opts.format,
		Diagnostics:    cmd.ErrOrStderr(),
		ProjectEnv:     projectEnv,
		ConnectTimeout: dbcli.DefaultConnectTimeout,
		// Strict CE owns the pinned process output contract. Suppress only the
		// Ptah-specific role coverage note; selector and safety diagnostics keep
		// their ordinary writer.
		SuppressRoleCoverageNote: opts.policy.IsStrictCE(),

		// Atlas-compatible surface; see internal/cli/atlas/schema_apply.go.
		IgnoreUnknownHCLNames: opts.policy.IgnoreUnknownHCLNames(),
		SQLTypeNames:          sqlschema.EngineTypeNames,
		UnrequestedSchemas:    atlasInspectUnrequestedSchemas(opts.policy),
		ValidateDesiredSchema: opts.policy.ValidateDesiredSchema,
		PrepareInspectedSchema: func(ctx context.Context, current *catalog.Database, info catalog.ServerInfo) (*catalog.Database, error) {
			return opts.policy.PrepareInspectedSchema(ctx, current, info.Dialect, runtime)
		},
		ValidateLiveObject:        atlasLiveSchemaObjectValidator(opts.policy),
		ValidateMigrationSource:   opts.policy.MigrationSourceValidator(opts.devURL),
		ValidateLocalSchemaSource: opts.policy.ValidateLocalSchemaSource,
		DevServerDisposable:       devServerDisposable,
		// Strict mode refuses a rendering that drops a SQLite virtual table's
		// module declaration; outside it the same condition is a diagnostic.
		// See stokaro/ptah#1028.
		ValidateRenderedVirtualTables: opts.policy.ValidateRenderedVirtualTables,
		OmitAtlasRefusedBlocks:        omitRefusedBlocks,
		CompatibilityHCLFraming:       true,
		// The `sql` helper writes the plan that creates the schema, as the
		// community binary's does, rather than the rendered description.
		SQLCreationPlan: runtime,
		DevURLDiagnostic: func(devURL string, source atlassource.Set) error {
			return atlasInspectDevURLDiagnostic(cmd.Context(), devURL, source)
		},
		Vars: schemaVars,
	})
	if err != nil {
		return cmdutil.Fail(cmd, atlasInspectDevRefusal(opts, projectEnv, err))
	}
	if web {
		if err := writeAtlasSchemaERD(cmd, atlasSchemaERD{
			schema:   rendered.Schema,
			title:    "Inspected schema",
			source:   atlasSchemaERDSource(opts.url),
			skipOpen: skipOpen,
		}); err != nil {
			return cmdutil.Fail(cmd, err)
		}
	}
	if path := strings.TrimSpace(opts.output); path != "" {
		if err := writeAtlasOutputFile(path, []byte(rendered.Rendered)); err != nil {
			return cmdutil.Fail(cmd, err)
		}
		return nil
	}
	fmt.Fprint(cmd.OutOrStdout(), rendered.Rendered)
	return nil
}

// atlasSchemaInspectCompatibilityFormat preserves the pinned Atlas CE
// interpretation of shorthand-looking template text. Exact bare hcl/sql/json
// and their whitespace-wrapped forms remain literal text, byte for byte.
// Explicit helper calls still reach the shared renderer.
//
// Bare dbml is literal too unless [atlasreport.TemplateExtensionsEnvVar] is
// on: measured on v1.3.0 against PostgreSQL 18, `--format dbml` writes `dbml`
// there. With the variable on it is the shorthand native `ptah schema inspect`
// reads it as, the DBML document. The variable is resolved whatever the
// format is, so a malformed value fails every run.
func atlasSchemaInspectCompatibilityFormat(format string) (string, error) {
	extended, err := atlasreport.ResolveTemplateExtensions()
	if err != nil {
		return "", err
	}
	switch strings.TrimSpace(format) {
	case "hcl", "sql", "json":
		return "{{ " + strconv.Quote(format) + " }}", nil
	case "dbml":
		if extended {
			return format, nil
		}
		return "{{ " + strconv.Quote(format) + " }}", nil
	}
	return format, nil
}

// atlasInspectOmitsRefusedBlocks is this surface's default for the top-level
// block types the pinned Atlas community binary refuses to read.
//
// It stands in for a binary that refuses a whole schema file for containing an
// extension, sequence or policy block, so by default it renders what that
// binary can read and reports what it left out on standard error
// (stokaro/ptah#1251). The capability is not deleted with it:
// PTAH_ATLAS_INSPECT_ALL_BLOCKS=1 restores every block Ptah models on this same
// surface, because compatibility never removes a capability (AGENTS.md). It is
// an environment variable rather than a flag because the conformance
// cli-surface tier asserts flag parity with that binary, and a flag it does not
// register would break the promise this surface exists to keep.
//
// Native `ptah schema inspect` never calls this and always describes every
// construct Ptah models.
func atlasInspectOmitsRefusedBlocks() (bool, error) {
	keep, err := atlashclrender.KeepAtlasRefusedBlocks()
	if err != nil {
		return false, err
	}
	return !keep, nil
}

// validateAtlasSchemaInspectOptions settles this verb's --url before any source
// is resolved.
//
// Three measured answers, not one. On the pinned community binary an
// absent --url is the plural required-flag refusal; an explicitly empty one
// gets past that check and is answered `missing scheme` by the desired-state
// layer -- this verb's URL names a source, not a connection, so it carries no
// `sql/sqlclient:` prefix; and a scheme that names no source kind at all is
// answered `sql/sqlclient: unknown driver`. A url supplied by atlas.hcl is
// already folded into opts.url by the caller, so it satisfies the first check
// exactly as a flag does. See internal/cli/atlas/compat_url_diagnostic.go.
func validateAtlasSchemaInspectOptions(cmd *cobra.Command, opts atlasSchemaInspectOptions) error {
	if !cmd.Flags().Changed("url") && strings.TrimSpace(opts.url) == "" {
		return atlasRequiredURLError(atlasRequiredURLPlural)
	}
	return atlasDesiredStateURLDiagnostic(contextOrBackground(cmd), opts.url)
}
