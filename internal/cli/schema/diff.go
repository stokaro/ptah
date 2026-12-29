package schema

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/difftypes"
	"ptah.run/core/schemaext"
	"ptah.run/core/selectext"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasreport"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlassource"
	"ptah.run/internal/cli/internal/checkscan"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/movedtables"
	"ptah.run/internal/cli/internal/secretrotation"
	"ptah.run/internal/cli/internal/serverversion"
	"ptah.run/internal/cli/internal/tablerebuild"
	"ptah.run/internal/devdocker"
	"ptah.run/internal/featurejson"
	"ptah.run/internal/providerselect"
)

const (
	diffFromFlag    = "from"
	diffToFlag      = "to"
	diffDevURLFlag  = "dev-url"
	diffIncludeFlag = "include"
	diffExcludeFlag = "exclude"
	diffFormatFlag  = "format"
)

type schemaDiffOptions struct {
	fromURLs       []string
	toURLs         []string
	devURL         string
	schemas        string
	include        []string
	exclude        []string
	format         string
	serverVersion  string
	connectTimeout string
	configPath     string
	envName        string
	// replay is what the replay guard is asked for the SQL the run loads or
	// replays on the dev database.
	replay dbcli.ReplayFlags
}

func newSchemaDiffCommand() *cobra.Command {
	opts := schemaDiffOptions{}
	cmd := &cobra.Command{
		Use:   "diff",
		Short: "Diff two arbitrary schema states",
		Long: `Calculate the SQL statements that migrate the --from schema state to the
--to schema state. Each side accepts local schema files (.hcl, .yaml, .yml,
.sql, or .dbml; repeatable), one directly connectable database URL whose live schema
is introspected, or one Atlas-format migration directory replayed on the
required --dev-url dev database. All URLs of one flag must be one source
kind.

The SQL dialect is pinned by --dev-url first, then by --from and --to
database URLs; local schema files alone still require --dev-url. When --from
is a schema file and --to is a database or a migration directory, the file is
created on the --dev-url database and read back before it is compared, so both
sides carry the server's spelling of every expression. The dev database is
reset for that, as it is for a replay, and a --dev-url that names the --from or
--to database is refused. On MySQL and MariaDB a file that names one database is
created inside the dev database under its name, and a file naming two is
refused. When both sides are schema files, a PostgreSQL-family --dev-url that
pins no search_path is connected to learn the schema it resolves a name
written without one to, and every statement names that schema. A --dev-url
given for the run, on the command line or through its environment variable, is
opened whatever the sides are, so one nothing answers on fails the run; a
docker:// value is read for its server and no container is started for two
schema files or two databases. A dev URL from the project file's dev: key is
opened only when the comparison uses it. Two SQL Server schema files are
compared under the names the dev database compares, so its URL is opened from
either source, beside --server-version too, and one nothing answers on fails
the run. A schema file or migration directory compared with a SQL Server --to
database is compared under the names that database compares. This makes
CI checks like "do these two schema files differ?" or "does this migration
directory converge to schema.hcl?" possible without touching a production
database. --schemas and --include positively select what both comparison
sides see; --exclude subtracts from the result, together with exclude in
ptah.yaml or atlas.hcl, which the flag adds to and never replaces. An
extension --ignore-extension or ignore_extensions in ptah.yaml names is neither
created nor dropped. A selected
object that depends on an unselected object refuses the diff with an explicit
diagnostic.
An --include selection that matches nothing on either side is refused instead
of reporting a synced schema to a CI check.

A MySQL or MariaDB URL that names no database is the whole server, compared
database by database: beside another server, as --from beside a file with no
--dev-url, and beside a --dev-url that names no database. Beside a --dev-url
naming one database, and as --to beside a --from file without one, it is
refused.`,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runSchemaDiff(cmd, opts)
		},
	}
	flags := cmd.Flags()
	flags.StringArrayVar(&opts.fromURLs, diffFromFlag, nil, "Current schema state: file path, database URL, or migration directory (repeatable)")
	flags.StringArrayVar(&opts.toURLs, diffToFlag, nil, "Desired schema state: file path, database URL, or migration directory (repeatable)")
	flags.StringVar(&opts.devURL, diffDevURLFlag, "", "Dev database URL used to choose the SQL dialect, replay migration-directory sources, "+
		"materialize a --from schema file compared with a database or directory, and place the unqualified names of two schema files")
	dbcli.RegisterURLScopedSchemasFlag(flags, &opts.schemas)
	flags.StringArrayVar(&opts.include, diffIncludeFlag, nil, "Schema objects to include in diffing (Atlas-style selectors)")
	flags.StringArrayVar(&opts.exclude, diffExcludeFlag, nil, "Schema objects to exclude from diffing (Atlas-style selectors)")
	// The values are read by name in nativeDiffPolicy.
	dbcli.RegisterIgnoreExtensionFlag(flags, new([]string))
	flags.StringVar(&opts.format, diffFormatFlag, "sql", "Output format: sql or json")
	// The dialect this resolves against is not known here -- it comes from
	// --dev-url or from a source URL -- so the value travels to
	// atlasschema.Diff and is resolved where the dialect is.
	serverversion.Register(flags, &opts.serverVersion)
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterConfigFlag(flags, &opts.configPath)
	dbcli.RegisterEnvFlag(flags, &opts.envName)
	dbcli.RegisterReplayFlags(flags, &opts.replay)
	tablerebuild.Register(cmd)
	movedtables.Register(cmd)
	checkscan.Register(cmd)
	secretrotation.Register(cmd)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runSchemaDiff(cmd *cobra.Command, opts schemaDiffOptions) error {
	if err := opts.replay.Attach(cmd); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	// Resolved before the project file is read, so a malformed declaration
	// fails every diff and not only one that replays a migration directory.
	devServerDisposable, err := devdocker.DisposableServerDeclared()
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	opts.devURL = dbcli.EffectiveString(
		cmd,
		diffDevURLFlag,
		opts.devURL,
		projectCfg.StringValue(projectconfig.StringDevURL),
	)
	if err := opts.replay.RequireDatabase(diffDevURLFlag, opts.devURL); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	policy, err := nativeDiffPolicy(cmd, projectCfg)
	if err != nil {
		return err
	}

	format := strings.ToLower(strings.TrimSpace(opts.format))
	switch format {
	case "", "sql":
		format = "sql"
	case "json":
	default:
		return cmdutil.Fail(cmd, fmt.Errorf("unsupported --%s %q: expected sql or json", diffFormatFlag, opts.format))
	}
	runtime, err := engineruntime.Resolve(cmd.Context(), diffTargets(opts)...)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if err := validateSchemaDiffSources(opts, runtime.Selections(), dbschema.NativeSources(cmd.Context())); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	exclude, excludeSources, err := dbcli.EffectiveExclude(cmd, diffExcludeFlag, opts.exclude, projectCfg, runtime.Selections())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	include, includeSource, err := dbcli.EffectiveInclude(cmd, diffIncludeFlag, opts.include, projectCfg, runtime.Selections())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(
		dbcli.EffectiveString(
			cmd,
			dbcli.ConnectTimeoutFlagName,
			opts.connectTimeout,
			projectCfg.StringValue(projectconfig.StringMigrationConnectTimeout),
		))
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	schemas, err := dbcli.EffectiveSchemas(cmd, opts.schemas, projectCfg.SchemasValue(), slices.Concat(opts.fromURLs, opts.toURLs)...)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}

	historyTables, err := dbcli.HistoryTables(projectCfg)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	declaredVars, err := dbcli.DeclaredVars(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	report, changes, err := atlasschema.DiffReportingChanges(cmd.Context(), atlasschema.DiffOptions{
		Vars:                declaredVars,
		ShowRefusedChanges:  true,
		Runtime:             runtime,
		FromURLs:            opts.fromURLs,
		ToURLs:              opts.toURLs,
		DevURL:              opts.devURL,
		SkipUnusedDevURL:    !dbcli.ChecksUnusedDevURL(cmd, diffDevURLFlag),
		ServerVersion:       opts.serverVersion,
		ServerVersionFlag:   "--" + serverversion.FlagName,
		Exclude:             exclude,
		ExcludeSources:      excludeSources,
		HistoryTables:       historyTables,
		Schemas:             schemas,
		Include:             include,
		IncludeSource:       includeSource,
		Policy:              policy,
		ConnectTimeout:      connectTimeout,
		Diagnostics:         cmd.ErrOrStderr(),
		NoteOneSchemaReads:  true,
		DevServerDisposable: devServerDisposable,
	})
	if errors.Is(err, atlasschema.ErrDevURLRequired) {
		err = dbcli.MissingProjectValue(projectCfg, err)
	}
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if format == "json" {
		return writeSchemaDiffJSON(cmd, report, changes, runtime.Codecs())
	}
	if err := atlasreport.WriteSchemaDiff(cmd.Context(), cmd.OutOrStdout(), atlasreport.NativeSchemaDiffFormat, report, runtime.Codecs()); err != nil {
		return cmdutil.Fail(cmd, err)
	}
	return nil
}

// diffTargets names every URL the diff reads, so the runtime holds the provider
// of each engine they name. A file source names no engine.
func diffTargets(opts schemaDiffOptions) []providerselect.Target {
	targets := []providerselect.Target{engineruntime.DevURL(opts.devURL)}
	for _, raw := range append(slices.Clone(opts.fromURLs), opts.toURLs...) {
		targets = append(targets, engineruntime.DatabaseURL(raw))
	}
	return targets
}

// validateSchemaDiffSources refuses what the diff cannot read before any
// database is contacted. databaseTargets are the URL schemes a provider serves
// for this invocation, which classify as database URLs.
func validateSchemaDiffSources(opts schemaDiffOptions, selections selectext.Set, databaseTargets map[string]string) error {
	if len(opts.fromURLs) == 0 {
		return fmt.Errorf("--%s is required", diffFromFlag)
	}
	if len(opts.toURLs) == 0 {
		return fmt.Errorf("--%s is required", diffToFlag)
	}
	// Malformed or unsupported --include selectors fail before any database
	// is contacted.
	if err := atlasfilter.ValidateIncludeSelectors(opts.include, selections); err != nil {
		return err
	}
	// Classification rejects unsupported schemes and source conflicts, and
	// migration-directory sources require a dev database, before any database
	// is contacted. --from is validated first, then --to.
	fromSet, err := atlassource.ClassifySet("--"+diffFromFlag, opts.fromURLs, atlassource.ProjectEnv{}, databaseTargets)
	if err != nil {
		return err
	}
	if err := fromSet.EnsureDevDatabase(opts.devURL); err != nil {
		return err
	}
	toSet, err := atlassource.ClassifySet("--"+diffToFlag, opts.toURLs, atlassource.ProjectEnv{}, databaseTargets)
	if err != nil {
		return err
	}
	return toSet.EnsureDevDatabase(opts.devURL)
}

// schemaDiffDocument is the native `schema diff --format json` document.
//
// It carries one comparison under two readings. "statements" is the DDL a
// migration would run, which answers "what will happen"; "changes" is the
// structural comparison those statements were planned from, which answers "what
// differs" -- a table name, a column, an enum value, each as its own field
// rather than a sentence a consumer has to parse back out of SQL.
//
// A consumer that only has the statements has to write a SQL parser to decide
// whether a diff touches one table, and that parser is wrong for every dialect
// it was not tested against (stokaro/ptah#1229).
type schemaDiffDocument struct {
	// FormatVersion is this document's, and it rises when a field's meaning
	// changes rather than when one is added. It matches the native plan
	// document's spelling so that a consumer reading both reads them the same
	// way.
	FormatVersion int `json:"format_version"`

	// Statements is empty, never absent, when the schemas are synced: an empty
	// array is a comparison that found nothing, and null would be a comparison
	// that did not run.
	Statements []string `json:"statements"`

	// Changes is the comparator's own model, serialized as it stands. An owner
	// change in it is written through the runtime's codecs as a
	// [schemaext.EncodedChange]: its subject and an envelope naming the owner,
	// the namespaced kind and the codec version.
	Changes *difftypes.SchemaDiff `json:"changes"`
	// ComparisonLimits name source coverage that an empty statement list does
	// not establish, including unread grants and account-visible databases.
	ComparisonLimits []atlasreport.SchemaDiffLimit `json:"comparison_limits,omitempty"`
}

// schemaDiffFormatVersion is the version stamped on the document above.
const schemaDiffFormatVersion = 1

// writeSchemaDiffJSON renders the diff as a stable JSON document for machine
// consumption in CI. Feature data is encoded through codecs, the registry of
// the runtime that compared the schemas.
func writeSchemaDiffJSON(cmd *cobra.Command, report atlasreport.SchemaDiff, changes *difftypes.SchemaDiff, codecs schemaext.Registry) error {
	statements := report.Statements()
	document, err := featurejson.MarshalIndent(cmd.Context(), codecs, schemaext.Desired, schemaDiffDocument{
		FormatVersion:    schemaDiffFormatVersion,
		Statements:       statements,
		Changes:          changes,
		ComparisonLimits: report.Limits,
	}, "", "  ")
	if err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("render schema diff JSON: %w", err))
	}
	document = append(document, '\n')
	if _, err := cmd.OutOrStdout().Write(document); err != nil {
		return cmdutil.Fail(cmd, fmt.Errorf("write schema diff JSON: %w", err))
	}
	return nil
}
