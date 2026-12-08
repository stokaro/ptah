// Package migrate implements the "ptah migrations" planning commands: "plan"
// prints migration SQL from schema differences, "generate" writes timestamped
// migration files, and "create" scaffolds empty migration files for manual
// SQL.
package migrate

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/config/projectconfig"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/core/sqlutil"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/cli/internal/checkscan"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/movedtables"
	"ptah.run/internal/cli/internal/secretrotation"
	"ptah.run/internal/cli/internal/tablerebuild"
	"ptah.run/internal/cli/internal/valuerounding"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/migrationnames"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/planartifact"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/revisiontable"
	"ptah.run/internal/roundingscan"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemaremoval"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/unmodelednote"
	"ptah.run/migration/generator"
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
	reportFormatFlag     = "report"
	attachFlag           = "attach"
	plainHTTPFlag        = "plain-http"
	excludeFlag          = "exclude"
	includeFlag          = "include"
)

type options struct {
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
		Long: `Plan migration SQL from the difference between a desired schema and a live database.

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
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	flags.BoolVar(&opts.checkDestructive, checkDestructiveFlag, false, "Fail when generated migration SQL contains destructive statements")
	flags.BoolVar(&opts.allowDestructive, allowDestructiveFlag, false, "Allow destructive statements when --check-destructive is set")
	flags.StringVar(&opts.reportFormat, reportFormatFlag, "text", "Safety report format: text, html, or json")
	flags.BoolVar(&opts.attach, attachFlag, false, "Attach the migration plan to the exact OCI schema artifact digest")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	flags.String(dbcli.ConfigFlagName, "", "Path to a ptah.yaml config file (default: ./ptah.yaml when present)")
	dbcli.RegisterProjectEnvFlag(flags)
	dbcli.RegisterExternalSchemaOptInFlag(flags)
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterURLScopedDatabaseSchemasFlag(flags, &opts.schemas)
	dbcli.RegisterIgnoreExtensionFlag(flags, &opts.ignoreExtensions)
	flags.StringArrayVar(&opts.exclude, excludeFlag, nil, "Schema objects to exclude from planning (Atlas-style selectors)")
	flags.StringArrayVar(&opts.include, includeFlag, nil,
		"Schema objects the plan may change, applied after --exclude; it neither creates nor drops anything else (Atlas-style selectors)")
	dbcli.RegisterMigrationsTableFlag(flags, new(string))
	dbcli.RegisterRevisionTableFormatFlag(flags, new(string))
	tablerebuild.Register(cmd)
	movedtables.Register(cmd)
	checkscan.Register(cmd)
	valuerounding.Register(cmd)
	secretrotation.Register(cmd)
}

// requestedPlanOptions reads what the operator asked this invocation to plan
// that a comparison alone would not: a table rebuild, CHECK additions without
// their scans, and the drop and create of a moved table.
func requestedPlanOptions(cmd *cobra.Command) (planext.Options, error) {
	rebuild, err := tablerebuild.Requested(cmd)
	if err != nil {
		return planext.Options{}, err
	}
	skipCheckScan, err := checkscan.Requested(cmd)
	if err != nil {
		return planext.Options{}, err
	}
	recreateMoved, err := movedtables.Requested(cmd)
	if err != nil {
		return planext.Options{}, err
	}
	return planext.Options{
		AllowTableRebuild:   rebuild,
		RecreateMovedTables: recreateMoved,
		SkipCheckScan:       skipCheckScan,
		Statements:          planstyle.Statements,
	}, nil
}

func migrateCommandWithOptions(cmd *cobra.Command, opts *options) error {
	out := cmd.OutOrStdout()
	reportFormat := strings.ToLower(strings.TrimSpace(opts.reportFormat))

	if err := sqlitevirtual.ValidateExplicitURLToggle(opts.dbURL); err != nil {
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
	schemaSourceEnv, err := dbcli.SchemaSourceProjectEnv(cmd, projectCfg)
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
	dbURL := dbcli.EffectiveString(
		cmd,
		dbURLFlag,
		opts.dbURL,
		projectCfg.StringValue(projectconfig.StringDatabaseURL),
	)

	if dbURL == "" {
		return dbcli.MissingProjectValue(projectCfg, fmt.Errorf("database URL is required"))
	}
	if reportFormat != "text" && reportFormat != "html" && reportFormat != "json" {
		return fmt.Errorf("unsupported report format %q", reportFormat)
	}
	dialect, err := providerurl.Dialect(cmd.Context(), dbURL)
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
	exclude, excludeSources, err := dbcli.EffectiveExclude(cmd, excludeFlag, opts.exclude, projectCfg, runtime.Selections())
	if err != nil {
		return err
	}
	selection, err := newPlanSelection(runtime, exclude, excludeSources, opts.include)
	if err != nil {
		return err
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(opts.connectTimeout)
	if err != nil {
		return err
	}
	requested, err := dbcli.EffectiveSchemas(cmd, opts.schemas, projectCfg.SchemasValue(), dbURL)
	if err != nil {
		return err
	}
	declaredVars, err := dbcli.DeclaredVars(cmd)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	loadOpts := schemaload.Options{
		DatabaseURL:     dbURL,
		RootDirs:        opts.rootDirs,
		Owners:          runtime,
		SchemaFiles:     opts.schemaFiles,
		ProjectEnv:      schemaSourceEnv,
		EnvSelectorFlag: dbcli.SchemaSourceEnvSelectorFlag(cmd),
		Commands:        commands,
		Dialect:         dialect,
		PlainHTTP:       opts.plainHTTP,
		Vars:            declaredVars,
	}
	rootsDisplay := loadOpts.Sources()

	if reportFormat == "text" {
		fmt.Fprintf(out, "Generating migration from %s to database %s\n", rootsDisplay, dburldisplay.Format(dbURL))
		fmt.Fprintln(out, "=== GENERATE MIGRATION SQL ===")
		fmt.Fprintln(out)
	}

	bookkeeping, err := revisionTables(cmd, projectCfg)
	if err != nil {
		return err
	}

	// 1. Connect first: the server names the dialect a SQL schema file is read
	// in, because a postgres:// URL reaches CockroachDB too (stokaro/ptah#3952).
	connectCtx, cancelConnect := dbcli.ConnectContext(cmd.Context(), connectTimeout)
	conn, err := dbschema.ConnectToDatabase(connectCtx, dbURL)
	cancelConnect()
	if err != nil {
		return fmt.Errorf("error connecting to database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)

	// 2. Resolve the desired schema from Go entities, schema files, and/or an
	// external command into one composite schema, then read the database.
	loadOpts.Dialect = conn.Info().Dialect
	loadOpts.NameFolding = conn.Info().NameFolding
	loadResult, err := schemaload.LoadResult(cmd.Context(), loadOpts)
	if err != nil {
		return err
	}
	if opts.attach && loadResult.OCI == nil {
		return fmt.Errorf("--attach requires exactly one OCI --schema-file source")
	}
	states, err := readPlanStates(cmd, conn, loadResult.Database, requested, bookkeeping, selection)
	if err != nil {
		return err
	}
	result, dbSchema, schemas := states.desired, states.current, states.schemas

	// 3. Compare schemas (dialect-aware: MySQL/MariaDB RESTRICT == NO ACTION)
	info := conn.Info()
	// The plan is printed or published and run later, on a session nobody
	// knows yet, so it is written for the default sql_mode; see
	// [backslashmode.ForLater].
	written := backslashmode.ForLater(info.Capabilities)
	if err := schemascope.RefuseOutsideTargetDatabase(info, result); err != nil {
		return err
	}
	compareOpts := dbcli.CompareOptionsIgnoringExtensions(cmd, opts.ignoreExtensions, projectCfg, nil)
	if err := secretrotation.Apply(cmd, compareOpts); err != nil {
		return err
	}
	diff, undecided, err := comparePlannedSchemas(cmd.Context(), conn, result, dbSchema, compareOpts, runtime)
	if err != nil {
		return fmt.Errorf("error comparing schemas: %w", err)
	}
	undecidednote.Report(cmd.Context(), cmd.ErrOrStderr(), undecided, "the database", "the desired schema")
	unmodelednote.Report(cmd.Context(), cmd.ErrOrStderr(), "the database", dbSchema)
	undescribed, err := schemascope.UndescribedRemovals(info, requested, result, diff)
	if err != nil {
		return fmt.Errorf("error comparing schemas: %w", err)
	}
	schemascope.WarnUndescribed(cmd.ErrOrStderr(), undescribed)
	if err := reviewRoundedValues(cmd, conn, diff); err != nil {
		return err
	}

	// 4. Display differences summary
	planOptions, err := requestedPlanOptions(cmd)
	if err != nil {
		return err
	}
	planOptions.Capabilities = written
	astNodes, err := planner.GenerateSchemaDiffASTWithOptions(cmd.Context(), runtime, diff, info.Dialect, planOptions)

	if err != nil {
		return fmt.Errorf("error generating migration plan: %w", err)
	}
	assessments, err := safety.AssessRenderedWithCapabilities(cmd.Context(), runtime, astNodes, info.Dialect, written)
	if err != nil {
		return fmt.Errorf("error assessing migration safety: %w", err)
	}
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
		if err := renderSafetyReport(out, reportFormat, assessments); err != nil {
			return fmt.Errorf("error rendering safety report: %w", err)
		}
		return planDestructiveRefusal(opts, assessments)
	}
	if err := renderSafetyReport(out, reportFormat, assessments); err != nil {
		return fmt.Errorf("error rendering safety report: %w", err)
	}
	if err := planDestructiveRefusal(opts, assessments); err != nil {
		return err
	}

	if !diff.HasChanges() {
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

	fmt.Fprintln(out, "-- Migration generated from schema differences")
	fmt.Fprintf(out, "-- Generated on: %s\n", "now") // You could add actual timestamp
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

// planStates are the two sides `migrations plan` compares, and the schemas the
// database was read at.
type planStates struct {
	desired *schemamodel.Database
	current *catalog.Database
	schemas []string
}

// planSelection is what narrows both sides of the plan: the exclusion, with
// where the run read each of its selectors, then the inclusion.
type planSelection struct {
	exclusion      atlasfilter.Exclusion
	excludeSources atlasfilter.ExcludeSources
	inclusion      atlasschema.Inclusion
}

// newPlanSelection resolves the exclude and include selectors, so a malformed
// one is refused before the target is connected.
func newPlanSelection(runtime any, exclude []string, excludeSources atlasfilter.ExcludeSources, include []string) (planSelection, error) {
	exclusion, err := atlasfilter.NewExclusion(runtime, exclude)
	if err != nil {
		return planSelection{}, fmt.Errorf("invalid --%s: %w", excludeFlag, err)
	}
	inclusion, err := atlasschema.NewInclusion(runtime, include)
	if err != nil {
		return planSelection{}, fmt.Errorf("invalid --%s: %w", includeFlag, err)
	}
	return planSelection{exclusion: exclusion, excludeSources: excludeSources, inclusion: inclusion}, nil
}

// readPlanStates reads the database at the scope a comparison with desired
// reads, leaves the revision tables out of it, and returns it beside desired,
// both without what the exclusion names and with only what the inclusion
// selects. An exclude selector that named nothing on either side is a warning
// on standard error, naming the source the selection records for it; include
// selectors that select nothing are refused.
//
// Both sides name their objects as the file `migrations generate` writes
// names them, through [migrationnames.Place], so the plan prints the
// statements of that file.
//
// The desired schema is filtered before the read, because the scope is
// resolved from what it declares: an excluded object does not bring its schema
// into the read. The same order holds in [ptah.run/migration/generator.PlanMigration].
func readPlanStates(
	cmd *cobra.Command,
	conn *dbschema.DatabaseConnection,
	desired *schemamodel.Database,
	requested, bookkeeping []string,
	selection planSelection,
) (planStates, error) {
	readCtx, desired, err := migrationnames.Place(cmd.Context(), conn.Info(), desired)
	if err != nil {
		return planStates{}, err
	}
	exclusion := selection.exclusion
	// Native patterns count from the connection's schema on every URL; the
	// realm-relative count is the Atlas contract `ptah-compat` takes from a URL
	// that names no schema.
	naming := atlasfilter.Naming{DefaultSchema: conn.Info().Schema, Dialect: conn.Info().Dialect, NameFolding: conn.Info().NameFolding}
	declared := desired
	desired, _, err = exclusion.Desired(desired, naming)
	if err != nil {
		// The selectors may come from the project file or PTAH_EXCLUDE as well
		// as the flag, so the wrap names none of them, as `migrations
		// generate` words the same failure.
		return planStates{}, fmt.Errorf("apply exclude selectors to the desired schema: %w", err)
	}
	schemas, err := schemascope.ComparisonReadNames(readCtx, conn.Info(), requested, conn, desired)
	if err != nil {
		return planStates{}, fmt.Errorf("error reading database schema: %w", err)
	}
	current, err := dbschema.ReadSchemaWithSchemasContext(selection.inclusion.ReadContext(exclusion.ReadContext(readCtx)), conn, schemas)
	if err != nil {
		return planStates{}, fmt.Errorf("error reading database schema: %w", err)
	}
	current = revisiontable.Without(current, bookkeeping)
	// A selector meets one spelling of a name the target reads as one on both
	// sides, the spelling the read found; see [schemascope.Pairing].
	if exclusion.Excludes() || selection.inclusion.Includes() {
		declared, err = schemascope.Target{Info: conn.Info(), Names: conn}.Respell(readCtx, declared, current)
		if err != nil {
			return planStates{}, fmt.Errorf("apply the selection: %w", err)
		}
	}
	// The desired side names a declared key by the key the database holds,
	// which only the read can say; the first pass decided which schemas to
	// read.
	naming.LiveKeys = atlasfilter.KeysOf(current)
	desired, desiredReport, err := exclusion.Desired(declared, naming)
	if err != nil {
		return planStates{}, fmt.Errorf("apply exclude selectors to the desired schema: %w", err)
	}
	current, currentReport, err := exclusion.Observed(current, naming)
	if err != nil {
		return planStates{}, fmt.Errorf("apply exclude selectors to the database schema: %w", err)
	}
	atlasfilter.ReportUnmatched(cmd.ErrOrStderr(), selection.excludeSources, desiredReport, currentReport)
	current, desired, err = selection.inclusion.Apply(cmd.Context(), schemascope.Target{Info: conn.Info(), Names: conn}, naming, current, desired)
	if err != nil {
		return planStates{}, err
	}
	return planStates{desired: desired, current: current, schemas: schemas}, nil
}

func countRenderedStatements(sql string) int {
	statements := sqlutil.SplitSQLStatements(sql)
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
	if err := schemaremoval.RefuseBlocked(diff); err != nil {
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
