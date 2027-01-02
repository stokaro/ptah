// Package migrate implements the "ptah migrations" planning commands: "plan"
// prints migration SQL from schema differences, "generate" writes timestamped
// migration files, and "create" scaffolds empty migration files for manual
// SQL.
package migrate

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/config/projectconfig"
	"ptah.run/core/difftypes"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/engine"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/cli/internal/checkscan"
	"ptah.run/internal/cli/internal/cmdflags"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/movedtables"
	"ptah.run/internal/cli/internal/outputformat"
	"ptah.run/internal/cli/internal/revisiontarget"
	"ptah.run/internal/cli/internal/secretrotation"
	"ptah.run/internal/cli/internal/tablerebuild"
	"ptah.run/internal/cli/internal/valuerounding"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/devclean"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/flagvalue"
	"ptah.run/internal/migrationstate"
	"ptah.run/internal/ociartifact"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/planartifact"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/rebuildrating"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/schemacompare"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemamode"
	"ptah.run/internal/schemaremoval"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/undecidednote"
	"ptah.run/migration/diffpolicy"
	"ptah.run/migration/generator"
	"ptah.run/migration/importer"
	"ptah.run/migration/migrationfile"
	"ptah.run/migration/planner"
	"ptah.run/migration/safety"
	"ptah.run/migration/schemadiff"
)

const (
	rootDirFlag          = "root-dir"
	schemaFileFlag       = "schema-file"
	schemaCmdFlag        = "schema-cmd"
	schemaFormatFlag     = "schema-format"
	dbURLFlag            = "db-url"
	checkDestructiveFlag = "check-destructive"
	allowDestructiveFlag = "allow-destructive"
	attachFlag           = "attach"
	plainHTTPFlag        = "plain-http"
	excludeFlag          = "exclude"
	includeFlag          = "include"
)

type options struct {
	replay           bool
	devURL           string
	rootDirs         []string
	schemaFiles      []string
	schemaCmd        string
	schemaFormat     string
	dbURL            string
	checkDestructive bool
	allowDestructive bool
	reportFormat     string
	attach           bool
	plainHTTP        bool
	connectTimeout   string
	schemas          string
	ignoreExtensions []string
	exclude          []string
	include          []string
}

func NewMigrateCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "plan",
		Short: "Plan migration SQL from schema differences",
		Long: `Plan the SQL to reach a desired schema. Supply --db-url to inspect a target
or --replay --dev-url URL --migrations-dir DIR to build the starting state on
a disposable database. Replay resets the dev database after the comparison.

The desired schema may come from repeatable SQL, YAML, HCL, or DBML files,
directories of Go annotations, an OCI schema artifact, or an external program.
The command prints the statements and their safety classification without
writing migration files.

--exclude leaves the objects it selects out of both the desired schema and the
database read, so the plan neither creates nor drops them. It takes the
selectors schema diff --exclude takes. Exclude in ptah.yaml or atlas.hcl
leaves its objects out the same way, and the flag adds to that list and never
replaces it.

--include keeps only the objects it selects on both sides, after --exclude,
as migrations generate --include does. Selectors that select nothing are
refused.

A column type change that converts values without an error and changes them,
such as a lower decimal scale or fractional-second precision, a decimal under a
floating-point type with fewer significant digits, a floating-point number under
a decimal or an integer, or a timestamp under a date, is refused while a row of the database holds a value the server would round or
cut, unless --allow-value-rounding is given. On PostgreSQL, CockroachDB,
YugabyteDB and ClickHouse the same holds for an array, element by element, and
on ClickHouse for a Map and a Tuple.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return migrateCommandWithOptions(cmd, &opts)
		},
	}
	registerFlags(cmd, &opts)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func registerFlags(cmd *cobra.Command, opts *options) {
	flags := cmd.Flags()
	flags.StringArrayVar(&opts.rootDirs, rootDirFlag, nil, "Root directory to scan for Go entities (repeatable; multiple roots merge into one composite schema; defaults to ./)")
	flags.StringArrayVar(&opts.schemaFiles, schemaFileFlag, nil, "SQL, YAML, HCL, DBML, or OCI desired-schema source (repeatable; combines with other sources)")
	flags.StringVar(&opts.schemaCmd, schemaCmdFlag, "", `External program whose stdout is the desired schema; run without a shell, split on whitespace. Example: "go run ./loader"`)
	flags.StringVar(&opts.schemaFormat, schemaFormatFlag, "sql", "Format of the --schema-cmd output: sql, hcl, or yaml")
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL to inspect unless --replay selects the migration directory")
	flags.BoolVar(&opts.replay, generateReplayFlag, false, "Plan against the state built by replaying the migration directory on --dev-url")
	flags.StringVar(&opts.devURL, generateDevURLFlag, "", "Disposable database for --replay. Ptah resets it after replay")
	flags.String(generateMigrationsDirFlag, "", "Directory of migrations to read with --replay")
	flags.String(generateDirFormatFlag, string(migrationfile.DirFormatAuto), "Migration directory format for --replay (auto, ptah or atlas)")
	flags.String(revisiontarget.AtlasEnvFlag, "", "Value exposed as .Env when rendering Atlas SQL template migrations")
	dbcli.RegisterReplayFlags(flags, new(dbcli.ReplayFlags))
	flags.BoolVar(&opts.checkDestructive, checkDestructiveFlag, false, "Fail when generated migration SQL contains destructive statements")
	flags.BoolVar(&opts.allowDestructive, allowDestructiveFlag, false, "Allow destructive statements when --check-destructive is set")
	outputformat.Register(flags, &opts.reportFormat, outputformat.Text, "Output format of the plan and its safety report: text, html, or json")
	flags.BoolVar(&opts.attach, attachFlag, false, "Attach the migration plan to the exact OCI schema artifact digest")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	flags.String(dbcli.ConfigFlagName, "", dbcli.ConfigFlagUsage())
	dbcli.RegisterProjectEnvFlag(flags)
	dbcli.RegisterExternalSchemaOptInFlag(flags)
	dbcli.RegisterSchemaCommandTimeout(flags)
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterURLScopedDatabaseSchemasFlag(flags, &opts.schemas)
	dbcli.RegisterIgnoreExtensionFlag(flags, &opts.ignoreExtensions)
	flags.StringArrayVar(&opts.exclude, excludeFlag, nil, "Schema objects to exclude from planning (Atlas-style selectors)")
	flags.StringArrayVar(&opts.include, includeFlag, nil,
		"Schema objects the plan may change, applied after --exclude; it neither creates nor drops anything else (Atlas-style selectors)")
	dbcli.RegisterMigrationsSchemaFlag(flags, new(string))
	dbcli.RegisterMigrationsTableFlag(flags, new(string))
	dbcli.RegisterRevisionTableFormatFlag(flags, new(string))
	tablerebuild.Register(cmd)
	movedtables.Register(cmd)
	checkscan.Register(cmd)
	valuerounding.Register(cmd)
	secretrotation.Register(cmd)
}

//nolint:gocyclo // Subcommand options share precedence and error reporting at dispatch.
func migrateCommandWithOptions(cmd *cobra.Command, opts *options) error {
	out := cmd.OutOrStdout()

	if !opts.replay {
		flags, err := dbcli.ReplayFlagsOf(cmd)
		if err != nil {
			return err
		}
		if err = flags.Attach(cmd); err != nil {
			return err
		}
		if err = flags.RequireDatabase(generateDevURLFlag); err != nil {
			return err
		}
	}
	target := opts.dbURL
	if opts.replay {
		target = opts.devURL
	}
	if err := sqlitevirtual.ValidateExplicitURLToggle(target); err != nil {
		return err
	}
	configPath, err := cmd.Flags().GetString(dbcli.ConfigFlagName)
	if err != nil {
		return err
	}
	projectCfg, err := dbcli.LoadProjectConfig(cmd, configPath)
	if err != nil {
		return err
	}
	commands, err := dbcli.ResolveExternalSchemaCommands(
		cmd,
		opts.schemaCmd,
		opts.schemaFormat,
		projectCfg,
	)
	if err != nil {
		return err
	}
	dbURL := dbcli.EffectiveString(cmd, dbURLFlag, opts.dbURL, projectCfg.StringValue(projectconfig.StringDatabaseURL))
	devURL := dbcli.EffectiveString(cmd, generateDevURLFlag, opts.devURL, projectCfg.StringValue(projectconfig.StringDevURL))
	if err := validateGenerateMode(cmd, projectCfg, devURL, dbURL); err != nil {
		return err
	}
	if !opts.replay && cmdflags.SetOnCommandLine(cmd.Flags(), generateMigrationsDirFlag) {
		return fmt.Errorf("--migrations-dir requires --replay")
	}
	reportFormat, err := flagvalue.OneOf(outputformat.FlagName, opts.reportFormat, "text", "html", "json")
	if err != nil {
		return err
	}
	opts.reportFormat = reportFormat
	var replay generateReplayOptions
	addressFlag := "--db-url"
	if opts.replay {
		resolved, release, err := resolvePlanReplay(cmd, opts, projectCfg, devURL)
		if err != nil {
			return err
		}
		defer release()
		replay = resolved
		dbURL = resolved.devURL
		addressFlag = "--dev-url"
	}
	dialect, err := providerurl.DialectFromFlag(cmd.Context(), dbURL, addressFlag)
	if err != nil {
		return err
	}
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
		return err
	}
	// The URL may come from the project file, so the runtime is resolved once
	// it is known: an engine a provider serves starts that provider here.
	runtime, err := engineruntime.Resolve(cmd.Context(), engineruntime.DatabaseURL(dbURL))
	if err != nil {
		return err
	}
	selection, err := resolvePlanSelection(cmd, opts, projectCfg, runtime)
	if err != nil {
		return err
	}
	connectTimeout, err := dbcli.ProjectConnectTimeout(cmd, opts.connectTimeout, projectCfg)
	if err != nil {
		return err
	}
	requested, err := dbcli.EffectiveSchemas(cmd, opts.schemas, projectCfg.SchemasValue(), dbURL)
	if err != nil {
		return err
	}
	loadOpts, err := dbcli.SchemaSourceOptions(cmd, projectCfg, dbcli.SchemaInputs{
		RootDirs: opts.rootDirs, SchemaFiles: opts.schemaFiles,
		Owners: runtime, PlainHTTP: opts.plainHTTP, Commands: commands,
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	loadOpts.DatabaseURL = dbURL
	loadOpts.Dialect = dialect
	rootsDisplay := loadOpts.Sources()

	if reportFormat == "text" {
		fmt.Fprintf(out, "Generating migration from %s to database %s\n", rootsDisplay, dburldisplay.Format(dbURL))
		fmt.Fprintln(out, "=== GENERATE MIGRATION SQL ===")
		fmt.Fprintln(out)
	}

	bookkeeping, err := planRevisionTables(cmd, projectCfg)
	if err != nil {
		return err
	}

	request := migrationstate.Request{
		Targets:              runtime,
		ServerObjects:        runtime.Codecs().ServerObjectKinds(),
		Selections:           runtime.Selections(),
		Schemas:              requested,
		RevisionTables:       bookkeeping.Names,
		RevisionTableSchemas: bookkeeping.Schemas,
		Exclusion:            selection.exclusion,
		ExcludeSources:       selection.excludeSources,
		Inclusion:            selection.inclusion,
		Diagnostics:          cmd.ErrOrStderr(),
	}
	preview := func(conn *dbschema.DatabaseConnection) error {
		return previewConnected(cmd, opts, conn, runtime, projectCfg, loadOpts, request)
	}
	if opts.replay {
		replay.connectTimeout = connectTimeout
		return withReplayedPlan(cmd, replay, func(ctx context.Context, conn *dbschema.DatabaseConnection, baseline devclean.Baseline, _ fs.FS) error {
			original := cmd.Context()
			defer cmd.SetContext(original)
			cmd.SetContext(readscope.Built(readscope.Qualified(ctx)))
			request.Environment = baseline.Environment()
			return preview(conn)
		})
	}
	// 1. Connect first: the server names the dialect a SQL schema file is read
	// in, because a postgres:// URL reaches CockroachDB too (stokaro/ptah#3952).
	conn, err := revisiontarget.Connect(cmd.Context(), dbURL, connectTimeout)
	if err != nil {
		return err
	}
	defer dbschema.CloseAndWarn(conn)

	// 2. Resolve the desired schema from Go entities, schema files, and/or an
	// external command into one composite schema, then read the database.
	return preview(conn)
}

// planDirFormat is the format a plan replays a directory in. A project can name
// the format of another tool. A plan writes no file, so it can read a directory of
// golang-migrate, whose files hold one direction each and are told apart by their
// names. The files of the other tools hold both directions, or names that Ptah does
// not read, so a replay would build the wrong state.
func planDirFormat(format string, flag bool) (migrationfile.DirFormat, error) {
	tool, err := importer.ParserByName(format)
	switch {
	case flag || err != nil:
		return migrationfile.ParseDirFormat(format)
	case tool.Name() == "golang-migrate":
		return migrationfile.DirFormatAuto, nil
	}
	return "", fmt.Errorf("--replay does not read the %s directory of the project: convert it with ptah migrations import, "+
		"and give the new directory with --migrations-dir and --dir-format ptah", tool.Name())
}

func resolvePlanReplay(cmd *cobra.Command, opts *options, cfg projectconfig.Config, devURL string) (generateReplayOptions, func(), error) {
	var replay generateReplayOptions
	variables, err := resolveGenerateVariables(cmd)
	if err != nil {
		return replay, nil, err
	}
	if err = variables.replay.RequireDatabase(generateDevURLFlag, devURL); err != nil {
		return replay, nil, err
	}
	// The directory and its format come from the same place as for `generate`, so
	// a plan reads the directory that the generated migration joins.
	target := revisiontarget.Read(cmd.Flags())
	if err := target.ApplyProject(cmd, cfg); err != nil {
		return replay, nil, err
	}
	if ociartifact.IsArtifactRef(target.MigrationsDir) {
		return replay, nil, fmt.Errorf("--migrations-dir requires a local directory for --replay")
	}
	replay.migrationsDir, err = resolveGenerateOutputDir(target.MigrationsDir, cfg)
	if err != nil {
		return replay, nil, err
	}
	replay.dirFormat, err = planDirFormat(target.DirFormat, cmd.Flags().Changed(generateDirFormatFlag))
	if err != nil {
		return replay, nil, err
	}
	replay.atlasEnv = target.AtlasEnv
	replay.policy = variables.integrity
	databases, err := resolveGenerateDatabases(cmd.Context(), devURL, "", variables.devServerDisposable)
	if err != nil {
		return replay, nil, err
	}
	replay.devURL = databases.devURL
	return replay, databases.release, nil
}

//nolint:gocognit,gocyclo // Online preview branches share a connection and must leave the database unchanged.
func previewConnected(cmd *cobra.Command, opts *options, conn *dbschema.DatabaseConnection, runtime *engine.Runtime, projectCfg projectconfig.Config, loadOpts schemaload.Options, request migrationstate.Request) error {
	out := cmd.OutOrStdout()
	reportFormat := opts.reportFormat
	rootsDisplay := loadOpts.Sources()
	dbURL := loadOpts.DatabaseURL
	loadOpts = loadOpts.ForServer(conn.Info())
	loadResult, err := schemaload.LoadResult(cmd.Context(), loadOpts)
	if err != nil {
		return err
	}
	if opts.attach && loadResult.OCI == nil {
		return fmt.Errorf("--attach requires exactly one OCI --schema-file source")
	}
	if opts.attach && !loadResult.OCI.Attachable {
		// Object storage keeps no referrers, so a plan attached there could
		// not be found from the artifact it describes.
		return fmt.Errorf(
			"--attach requires an OCI --schema-file source in a registry: %s is in object storage, which keeps no referrers",
			loadResult.OCI.Reference,
		)
	}
	cmd.SetContext(atlasschema.ProjectDiffPolicy(projectCfg).PlanningContext(cmd.Context(), cmd.ErrOrStderr()))
	desired := loadResult.Database
	if opts.replay {
		desired, err = schemacompare.PlaceUnqualifiedNames(conn.Info(), desired)
		if err != nil {
			return err
		}
	}
	states, err := migrationstate.Read(cmd.Context(), conn, desired, request)
	if err != nil {
		return err
	}
	result, dbSchema, schemas := states.Desired, states.Current, states.Schemas

	// 3. Compare schemas (dialect-aware: MySQL/MariaDB RESTRICT == NO ACTION)
	info := conn.Info()
	// The plan is printed or published and run later, on a session nobody
	// knows yet, so it is written for the default sql_mode; see
	// [backslashmode.ForLater].
	written := backslashmode.ForLater(info.Capabilities)
	if err := schemascope.RefuseOutsideTargetDatabase(info, result); err != nil {
		return err
	}
	projectPolicy := atlasschema.ProjectDiffPolicy(projectCfg).ForDialect(info.Dialect)
	diff, skipped, err := previewMigrationDiff(cmd, opts, conn, states, request.Schemas, projectCfg, projectPolicy, runtime)
	if err != nil {
		return err
	}

	// 4. Display differences summary
	policy, err := generateDiffPolicy(cmd, projectCfg)
	if err != nil {
		return err
	}
	policy.ConcurrentIndex = projectPolicy.ConcurrentIndexCreate
	policy.ConcurrentIndexCreateDisabled = projectPolicy.ConcurrentIndexCreateDisabled
	policy.ConcurrentIndexDrop = projectPolicy.ConcurrentIndexDrop
	policy.NotNullLockSafe = projectPolicy.NotNullLockSafe
	policy.MaterializedLockSafe = projectPolicy.MaterializedLockSafe
	policy.Clauses = projectPolicy.Clauses
	policy.AllowTableRebuild = policy.AllowTableRebuild || projectPolicy.AllowsTableRebuild(info.Dialect)
	info.Capabilities = written
	planOptions, err := policy.PreviewOptions(diff, result, dbSchema, info)
	if err != nil {
		return err
	}
	astNodes, err := planner.GenerateSchemaDiffASTWithOptions(cmd.Context(), runtime, diff, info.Dialect, planOptions)

	if err != nil {
		return fmt.Errorf("error generating migration plan: %w", err)
	}
	assessments, err := safety.AssessRenderedWithCapabilities(cmd.Context(), runtime, astNodes, info.Dialect, written)
	if err != nil {
		return fmt.Errorf("error assessing migration safety: %w", err)
	}
	rebuildrating.Refine(info.Dialect, dbSchema, assessments)
	if opts.attach {
		report, err := planartifact.NewReport(
			cmd.Context(), runtime,
			loadResult.OCI.Descriptor,
			dbSchema,
			info.Dialect,
			written,
			schemas,
			assessments,
		)
		if err != nil {
			return fmt.Errorf("build OCI migration plan: %w", err)
		}
		if _, err := planartifact.Publish(
			cmd.Context(),
			loadResult.OCI.Client,
			loadResult.OCI.Reference,
			loadResult.OCI.Descriptor,
			report,
		); err != nil {
			return fmt.Errorf("publish OCI migration plan: %w", err)
		}
	}
	if reportFormat == "html" || reportFormat == "json" {
		schemacompare.ReportOmitted(cmd.ErrOrStderr(), skipped)
		if err := renderSafetyReport(out, reportFormat, assessments); err != nil {
			return fmt.Errorf("error rendering safety report: %w", err)
		}
		return planDestructiveRefusal(opts, assessments)
	}
	for _, omitted := range skipped {
		fmt.Fprintln(out, sqlutil.LineComment(omitted.Comment()))
	}
	if err := renderSafetyReport(out, reportFormat, assessments); err != nil {
		return fmt.Errorf("error rendering safety report: %w", err)
	}
	if err := planDestructiveRefusal(opts, assessments); err != nil {
		return err
	}

	if !enumrebuild.Plans(diff) {
		return nil
	}

	// 5. Generate migration SQL
	fmt.Fprintln(out, "=== MIGRATION SQL ===")
	fmt.Fprintln(out)

	rendered, err := renderer.Render(cmd.Context(), runtime, renderer.Request{Target: info.Dialect, Capabilities: written, Nodes: astNodes, Form: renderer.FormText})
	if err != nil {
		return fmt.Errorf("error rendering SQL: %w", err)
	}
	omissionnote.Report(cmd.Context(), cmd.ErrOrStderr(), rendered.Omissions)

	// The header holds no time, so two plans of one difference are equal.
	fmt.Fprintln(out, "-- Migration generated from schema differences")
	fmt.Fprintf(out, "%s\n", sqlutil.LineComment("Source: "+rootsDisplay))
	fmt.Fprintf(out, "%s\n", sqlutil.LineComment("Target: "+dburldisplay.Format(dbURL)))
	fmt.Fprintln(out)

	migrationSQL, err := rendered.SQL()
	if err != nil {
		return err
	}
	fmt.Fprint(out, migrationSQL)
	if !strings.HasSuffix(migrationSQL, "\n") {
		fmt.Fprintln(out)
	}

	fmt.Fprintln(out)
	fmt.Fprintf(out, "Generated %d migration statements.\n", countRenderedStatements(migrationSQL))
	fmt.Fprintln(out, "⚠️  Review the SQL carefully before executing!")

	return nil
}

// reviewRoundedValues refuses a plan that converts a column to a type keeping
// fewer digits after the point while the database holds a value the
// conversion would change, unless --allow-value-rounding asks for it, which
// warns of each such column instead. The file `migrations generate` writes for
// the same plan reads the rows again where it runs.
func reviewRoundedValues(cmd *cobra.Command, conn *dbschema.DatabaseConnection, diff *difftypes.SchemaDiff) error {
	allowed, err := valuerounding.Requested(cmd)
	if err != nil {
		return err
	}
	policy := roundingscan.Policy{Allowed: allowed, Request: valuerounding.Request}
	_, err = policy.Review(cmd.Context(), conn, roundingscan.Changes(diff, conn.Info().Dialect))
	return err
}

// planSelection is what narrows both sides of the plan: the exclusion, with
// where the run read each of its selectors, then the inclusion.
type planSelection struct {
	exclusion      atlasfilter.Exclusion
	excludeSources atlasfilter.ExcludeSources
	inclusion      atlasschema.Inclusion
}

// resolvePlanSelection reads the exclude and include selectors of the run: the
// flags and the project's lists together, resolved under runtime.
func resolvePlanSelection(
	cmd *cobra.Command,
	opts *options,
	projectCfg projectconfig.Config,
	runtime *engine.Runtime,
) (planSelection, error) {
	exclude, excludeSources, err := dbcli.EffectiveExclude(cmd, excludeFlag, opts.exclude, projectCfg, runtime.Selections())
	if err != nil {
		return planSelection{}, err
	}
	include, includeSource, err := dbcli.EffectiveInclude(cmd, includeFlag, opts.include, projectCfg, runtime.Selections())
	if err != nil {
		return planSelection{}, err
	}
	return newPlanSelection(runtime, exclude, excludeSources, include, includeSource)
}

// newPlanSelection resolves the exclude and include selectors, so a malformed
// one is refused before the target is connected. includeSource names the project
// list behind include, and is empty for --include.
func newPlanSelection(
	runtime any,
	exclude []string,
	excludeSources atlasfilter.ExcludeSources,
	include []string,
	includeSource string,
) (planSelection, error) {
	exclusion, err := atlasfilter.NewExclusion(runtime, exclude)
	if err != nil {
		return planSelection{}, fmt.Errorf("invalid --%s: %w", excludeFlag, err)
	}
	inclusion, err := schemacompare.NewInclusion(runtime, include)
	if err != nil {
		return planSelection{}, fmt.Errorf("invalid --%s: %w", includeFlag, err)
	}
	return planSelection{exclusion: exclusion, excludeSources: excludeSources, inclusion: inclusion.WrittenAs(includeSource)}, nil
}

func countRenderedStatements(sql string) int {
	statements := sqlutil.SplitStatementsWithComments(sql)
	count := 0
	for _, statement := range statements {
		if strings.TrimSpace(sqlutil.StripComments(statement)) != "" {
			count++
		}
	}
	if count == 0 && strings.TrimSpace(sqlutil.StripComments(sql)) != "" {
		return 1
	}
	return count
}

func renderSafetyReport(w io.Writer, format string, assessments []safety.StatementAssessment) error {
	switch format {
	case "text":
		return safety.RenderText(w, assessments)
	case "html":
		return safety.RenderHTML(w, assessments)
	case "json":
		return safety.RenderJSON(w, assessments)
	default:
		return fmt.Errorf("unsupported report format %q", format)
	}
}

// planCompareOptions is what the comparison of a plan is asked beside the two
// schemas: the extensions to leave alone, the order of an enum to change and the
// secrets to rotate.
func planCompareOptions(cmd *cobra.Command, opts *options, projectCfg projectconfig.Config, base *config.CompareOptions) (*config.CompareOptions, error) {
	compareOpts := dbcli.CompareOptionsIgnoringExtensions(cmd, opts.ignoreExtensions, projectCfg, base)
	if err := enumrebuild.RequestReorder(compareOpts); err != nil {
		return nil, err
	}
	return compareOpts, secretrotation.Apply(cmd, compareOpts)
}

// comparePlannedSchemas compares desired with current for a plan, and refuses
// a comparison that withheld a drop: a plan without the drop would not
// converge, and one with it would remove what the selection keeps.
func comparePlannedSchemas(
	ctx context.Context,
	conn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	current *catalog.Database,
	opts *config.CompareOptions,
	runtime schemadiff.DatabaseRuntime,
) (*difftypes.SchemaDiff, schemadiff.Diagnostics, error) {
	diff, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(ctx, conn, desired, current, opts, runtime)
	if err != nil {
		return nil, schemadiff.Diagnostics{}, err
	}
	return diff, undecided, nil
}

// planDestructiveRefusal refuses a plan whose assessments hold a destructive
// statement when --check-destructive is set and --allow-destructive is not,
// in the words migrations generate refuses one with, and returns nil
// otherwise.
func planDestructiveRefusal(opts *options, assessments []safety.StatementAssessment) error {
	if !opts.checkDestructive || opts.allowDestructive {
		return nil
	}
	destructive := safety.DestructiveAssessments(assessments)
	if len(destructive) == 0 {
		return nil
	}
	return refuseDestructive(checkDestructiveFlag, allowDestructiveFlag, &generator.DestructiveStatementsError{Destructive: destructive})
}

func previewMigrationDiff(
	cmd *cobra.Command,
	opts *options,
	conn *dbschema.DatabaseConnection,
	states migrationstate.States,
	requested []string,
	projectCfg projectconfig.Config,
	projectPolicy atlasschema.DiffPolicy,
	runtime *engine.Runtime,
) (*difftypes.SchemaDiff, []diffpolicy.SkippedChange, error) {
	info := conn.Info()
	result, dbSchema := states.Desired, states.Current
	compareOpts, err := planCompareOptions(cmd, opts, projectCfg, projectPolicy.CompareOptions())
	if err != nil {
		return nil, nil, err
	}
	if opts.replay {
		compareOpts = replayedCompareOptions(compareOpts)
	}
	diff, undecided, err := comparePlannedSchemas(cmd.Context(), conn, result, dbSchema, compareOpts, runtime)
	if err != nil {
		return nil, nil, fmt.Errorf("error comparing schemas: %w", err)
	}
	if err := projectPolicy.ReviewOtherDialects(cmd.ErrOrStderr(), diff, info.Dialect, info.Capabilities); err != nil {
		return nil, nil, err
	}
	diff, skipped := schemacompare.ApplyDiffPolicy(diff, projectPolicy, info.Dialect)
	if err := schemaremoval.RefuseBlocked(diff); err != nil {
		return nil, nil, err
	}
	if err := schemamode.RefuseDrops(runtime, projectPolicy.UndecidedSchemaObjects, diff, result); err != nil {
		return nil, nil, err
	}
	undecidednote.Report(cmd.Context(), cmd.ErrOrStderr(), undecided, "the database", "the desired schema")
	undescribed, err := schemascope.UndescribedRemovals(info, requested, result, diff)
	if err != nil {
		return nil, nil, fmt.Errorf("error comparing schemas: %w", err)
	}
	schemascope.WarnUndescribed(cmd.ErrOrStderr(), undescribed)
	if err := reviewRoundedValues(cmd, conn, diff); err != nil {
		return nil, nil, err
	}
	return diff, skipped, nil
}
