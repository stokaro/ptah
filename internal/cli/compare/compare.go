// Package compare implements "ptah schema compare", which builds the desired
// schema from Go entities or schema files and reports how it differs from a
// live database.
package compare

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"ptah.run/catalog"
	"ptah.run/config"
	"ptah.run/config/projectconfig"
	"ptah.run/core/difftypes"
	"ptah.run/core/planext"
	"ptah.run/core/renderer"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/backslashmode"
	"ptah.run/internal/cli/internal/checkscan"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/diffreport"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/movedtables"
	"ptah.run/internal/cli/internal/secretrotation"
	"ptah.run/internal/cli/internal/tablerebuild"
	"ptah.run/internal/dbexprprobe"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/devreach"
	"ptah.run/internal/enumrebuild"
	"ptah.run/internal/genexprprobe"
	"ptah.run/internal/invalidindex"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/planstyle"
	"ptah.run/internal/providerurl"
	"ptah.run/internal/readscope"
	"ptah.run/internal/routineloss"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemaremoval"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/schemavalidate"
	"ptah.run/internal/sqlitevirtual"
	"ptah.run/internal/undecidednote"
	"ptah.run/internal/unmodelednote"
	"ptah.run/internal/unreadtables"
	"ptah.run/internal/urlname"
	"ptah.run/internal/viewrename"
	"ptah.run/migration/planner"
	"ptah.run/migration/schemadiff"
)

const (
	rootDirFlag      = "root-dir"
	schemaFileFlag   = "schema-file"
	schemaCmdFlag    = "schema-cmd"
	schemaFormatFlag = "schema-format"
	dbURLFlag        = "db-url"
	devURLFlag       = "dev-url"
	exitCodeFlag     = "exit-code"
	plainHTTPFlag    = "plain-http"
	includeFlag      = "include"
	excludeFlag      = "exclude"
)

type options struct {
	rootDirs         []string
	schemaFiles      []string
	schemaCmd        string
	schemaFormat     string
	dbURL            string
	devURL           string
	exitOnDiff       bool
	connectTimeout   string
	schemas          string
	include          []string
	exclude          []string
	plainHTTP        bool
	ignoreExtensions []string
}

func NewCompareCommand() *cobra.Command {
	opts := options{}
	cmd := &cobra.Command{
		Use:   "compare",
		Short: "Compare a desired schema with a live database",
		Long: `Compare a desired schema with a live database.

The desired schema may come from repeatable SQL, YAML, HCL, or DBML files,
directories of Go annotations, an OCI schema artifact, or an external program.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return compareCommand(cmd, &opts)
		},
	}
	registerFlags(cmd, &opts)
	cmdutil.ConfigureCommand(cmd)
	return cmd
}

func registerFlags(cmd *cobra.Command, opts *options) {
	flags := cmd.Flags()
	flags.StringArrayVar(&opts.rootDirs, rootDirFlag, nil, "Root directory to scan for Go entities (repeatable; multiple roots merge into one composite schema; defaults to ./)")
	flags.StringArrayVar(&opts.schemaFiles, schemaFileFlag, nil, "SQL, YAML, HCL, DBML, or OCI desired-schema source (repeatable; combines with other sources)")
	flags.StringVar(&opts.schemaCmd, schemaCmdFlag, "", `External program whose stdout is the desired schema; run without a shell, split on whitespace. Example: "go run ./loader"`)
	flags.StringVar(&opts.schemaFormat, schemaFormatFlag, "sql", "Format of the --schema-cmd output: sql, hcl, or yaml")
	flags.StringVar(&opts.dbURL, dbURLFlag, "", "Database URL (required). Example: postgres://localhost:5432/dbname")
	flags.StringVar(&opts.devURL, devURLFlag, "", "Dev database URL, used to ask the target engine how it spells a declared generated-column expression. "+
		"Only Oracle needs one; every other engine stores the expression it was given. Defaults to dev in the project file")
	flags.BoolVar(&opts.exitOnDiff, exitCodeFlag, false, "Exit with 1 when the schema diff is non-empty, or when a declared object or the expression of a generated column could not be decided")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	flags.String(dbcli.ConfigFlagName, "", "Path to a ptah.yaml config file (default: ./ptah.yaml when present)")
	dbcli.RegisterProjectEnvFlag(flags)
	dbcli.RegisterExternalSchemaOptInFlag(flags)
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterURLScopedSchemasFlag(flags, &opts.schemas)
	flags.StringArrayVar(&opts.include, includeFlag, nil, "Schema objects to include in the comparison (Atlas-style selectors)")
	flags.StringArrayVar(&opts.exclude, excludeFlag, nil, "Schema objects to exclude from the comparison (Atlas-style selectors)")
	dbcli.RegisterIgnoreExtensionFlag(flags, &opts.ignoreExtensions)
	tablerebuild.Register(cmd)
	movedtables.Register(cmd)
	checkscan.Register(cmd)
	secretrotation.Register(cmd)
}

func compareCommand(cmd *cobra.Command, opts *options) error {
	out := cmd.OutOrStdout()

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
	dialect, err := providerurl.DialectFromFlag(cmd.Context(), dbURL, "--db-url")
	if err != nil {
		return err
	}
	// The URL may come from the project file, so the runtime is resolved once
	// it is known: an engine a provider serves starts that provider here.
	runtime, err := engineruntime.Resolve(cmd.Context(), engineruntime.DatabaseURL(dbURL))
	if err != nil {
		return err
	}
	if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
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
	exclude, excludeSources, err := dbcli.EffectiveExclude(cmd, excludeFlag, opts.exclude, projectCfg, runtime.Selections())
	if err != nil {
		return err
	}
	include, includeSource, err := dbcli.EffectiveInclude(cmd, includeFlag, opts.include, projectCfg, runtime.Selections())
	if err != nil {
		return err
	}
	historyTables, err := dbcli.HistoryTables(projectCfg)
	if err != nil {
		return err
	}
	selection := atlasschema.LiveSelection{
		Schemas:        requested,
		Include:        include,
		IncludeSource:  includeSource,
		Exclude:        exclude,
		ExcludeSources: excludeSources,
		HistoryTables:  historyTables,
		Diagnostics:    cmd.ErrOrStderr(),
	}
	if err := selection.Validate(runtime.Selections()); err != nil {
		return err
	}
	ctx := selection.ReadContext(cmd.Context(), runtime.Selections())

	declaredVars, err := dbcli.DeclaredVars(cmd)
	if err != nil {
		return err
	}

	loadOpts := schemaload.Options{
		RootDirs:    opts.rootDirs,
		Owners:      runtime,
		SchemaFiles: opts.schemaFiles,
		Commands:    commands,
		Dialect:     dialect,
		PlainHTTP:   opts.plainHTTP,
		Vars:        declaredVars,
	}

	fmt.Fprintf(out, "Comparing schema from %s with database %s\n", loadOpts.Sources(), dburldisplay.Format(dbURL))
	fmt.Fprintln(out, "=== SCHEMA COMPARISON ===")
	fmt.Fprintln(out)

	// 1. Connect first: the server names the dialect a SQL schema file is read
	// in. A postgres:// URL reaches CockroachDB too, and read as PostgreSQL a
	// CockroachDB file loses what only CockroachDB spells, such as an index's
	// NOT VISIBLE, which then reads as part of its WHERE condition. `schema
	// apply` and `schema plan` read the file the same way. A MySQL or MariaDB
	// URL that names no database is the whole server, as `schema apply` reads
	// it, so the comparison reports the changes apply would make there.
	connectCtx, cancelConnect := dbcli.ConnectContext(ctx, connectTimeout)
	conn, err := dbschema.ConnectToServer(connectCtx, dbURL)
	cancelConnect()
	if err != nil {
		return fmt.Errorf("error connecting to database: %w", err)
	}
	defer dbschema.CloseAndWarn(conn)

	// 2. Resolve the desired schema from Go entities, schema files, and/or an
	// external command into one composite schema, then read the database.
	loadOpts.Dialect = conn.Info().Dialect
	loadOpts.NameFolding = conn.Info().NameFolding
	loadOpts.DatabaseURL = conn.Info().URL
	result, err := schemaload.LoadContext(ctx, loadOpts)
	if err != nil {
		return err
	}
	// Placed and read as `schema apply` places and reads them, so the
	// comparison shows the plan apply computes; see
	// [atlasschema.PlaceUnqualifiedNames] and [readscope.Qualified]. Apply
	// refuses some of those plans before it runs them, such as a bare name
	// whose plan drops a table of another schema with its rows; compare shows
	// such a plan as a difference.
	result, err = atlasschema.PlaceUnqualifiedNames(conn.Info(), result)
	if err != nil {
		return err
	}
	// Refused as `schema apply` refuses it, on the placed schema and ahead of
	// the selection: an index or key cannot name an undeclared column. See [schemavalidate.CollectTargetColumnReferenceProblems].
	problems, err := schemavalidate.CollectTargetColumnReferenceProblems(runtime, result, conn.Info().Dialect)
	if err != nil {
		return err
	}
	if len(problems) != 0 {
		return errors.New(problems[0].String())
	}
	ctx = readscope.Qualified(ctx)

	schemas, err := schemascope.ComparisonReadNames(ctx, conn.Info(), requested, conn, result)
	if err != nil {
		return fmt.Errorf("error reading database schema: %w", err)
	}
	dbSchema, err := dbschema.ReadSchemaWithSchemasContext(ctx, conn, schemas)
	if err != nil {
		return fmt.Errorf("error reading database schema: %w", err)
	}

	// 3. Compare schemas (dialect-aware: MySQL/MariaDB RESTRICT == NO ACTION)
	info := conn.Info()
	selection.Names = conn
	dbSchema, result, err = selection.Apply(ctx, runtime, info, dbSchema, result)
	if err != nil {
		return err
	}
	if err := schemascope.RefuseOutsideTargetDatabase(info, result); err != nil {
		return err
	}
	compareOpts, err := resolveGeneratedExpressions(ctx, runtime, effectiveDevDatabase(cmd, opts.devURL, projectCfg), connectTimeout, info, result)
	if err != nil {
		return err
	}
	compareOpts = dbcli.CompareOptionsIgnoringExtensions(cmd, opts.ignoreExtensions, projectCfg, compareOpts)
	// The differences are the connected server's, as `schema apply` finds
	// them; see [config.CompareOptions.PlansForConnectedServer]. The SQL
	// printed below is written for later, and says where it cannot keep a
	// difference.
	compareOpts.PlansForConnectedServer = true
	if err := enumrebuild.RequestReorder(compareOpts); err != nil {
		return err
	}
	if err := secretrotation.Apply(cmd, compareOpts); err != nil {
		return err
	}
	diff, undecided, err := schemadiff.CompareWithDatabaseReportingUndecidedAdditions(
		ctx, conn, result, dbSchema, compareOpts, runtime,
	)
	if err != nil {
		return fmt.Errorf("error comparing schemas: %w", err)
	}
	if err := atlasschema.ProjectDiffPolicy(projectCfg).RefuseUndecidedDrops(runtime, diff, result, info.Dialect); err != nil {
		return err
	}
	undescribed, err := schemascope.UndescribedRemovals(info, requested, result, diff)
	if err != nil {
		return fmt.Errorf("error comparing schemas: %w", err)
	}
	schemascope.WarnUndescribed(cmd.ErrOrStderr(), undescribed)
	schemaremoval.Report(cmd.ErrOrStderr(), diff)

	// 4. Display differences: every category the comparator recorded, then the
	// SQL that reconciles them.
	rebuild, err := tablerebuild.Requested(cmd)
	if err != nil {
		return err
	}
	skipCheckScan, err := checkscan.Requested(cmd)
	if err != nil {
		return err
	}
	recreateMoved, err := movedtables.Requested(cmd)
	if err != nil {
		return err
	}
	// The SQL is printed and run later, on a session nobody knows yet, so it
	// is written for the default sql_mode; see [backslashmode.ForLater].
	plan, refused, err := enumrebuild.Shown(diff, func(diff *difftypes.SchemaDiff) (planner.RenderedPlan, error) {
		return planner.GenerateSchemaDiffTextPlan(
			cmd.Context(), runtime,
			diff, info.Dialect, planext.Options{
				Capabilities:        backslashmode.ForLater(info.Capabilities),
				AllowTableRebuild:   rebuild,
				RecreateMovedTables: recreateMoved,
				SkipCheckScan:       skipCheckScan,
				Statements:          planstyle.Statements,
			},
		)
	})
	if err != nil {
		return fmt.Errorf("error generating schema diff SQL: %w", err)
	}
	omissionnote.Report(cmd.Context(), cmd.ErrOrStderr(), plan.Result.Omissions)
	statements, err := comparisonStatements(plan)
	if err != nil {
		return fmt.Errorf("error generating schema diff SQL: %w", err)
	}
	writeComparison(cmd.Context(), out, cmd.ErrOrStderr(), diff, undecided, unmodelednote.NotCompared(result, dbSchema), statements, refused, info.Dialect)

	if opts.exitOnDiff {
		return nonEmptyDiffExitCode(diff, undecided)
	}
	return nil
}

// comparisonStatements keeps the delimiters the ordinary renderer wrote.
// Provider execution units need separate lines in the human report because
// joining their exact fragments can place adjacent statements on one line.
func comparisonStatements(plan planner.RenderedPlan) ([]string, error) {
	if plan.Result.ExecutableUnits {
		return plan.Statements()
	}
	sql, err := plan.SQL()
	if err != nil {
		return nil, err
	}
	return []string{sql}, nil
}

// writeComparison reports the comparison result: first the change categories
// the comparator recorded, then the planner's SQL for them.
//
// The categories are listed from the diff's own fields (see
// internal/cli/internal/diffreport), so a difference is reported whether or not the
// dialect planner turned it into a statement. Reporting only the SQL is what
// made "ptah schema compare" print an empty diff for row-level security
// changes it had detected (stokaro/ptah#1284): a category no planner path
// reads renders as nothing, and nothing is indistinguishable from agreement.
//
// The declared objects the comparison withheld as undecided are reported too,
// on both streams: named on standard output beside the differences, and
// explained on standard error in the warning `ptah-compat schema diff` prints.
// No statement is planned for one, so a report of the differences alone says
// "No schema differences detected." about a database the comparison could not
// check (stokaro/ptah#3834).
//
// What the database holds of a kind nothing compares is named on standard output
// too, for the same reason: no difference can come from one, so a report of the
// differences alone says the same sentence about an object nothing looked at.
func writeComparison(
	ctx context.Context,
	out, errOut io.Writer,
	diff *difftypes.SchemaDiff,
	undecided schemadiff.Diagnostics,
	unmodeled []catalog.UnmodeledObject,
	statements []string,
	refused []*enumrebuild.RefusedError,
	dialect string,
) {
	undecidednote.Report(ctx, errOut, undecided, "the database", "the desired schema")
	reportSkipped(errOut, diff)
	viewrename.Report(errOut, diff, dialect)
	routineloss.Report(errOut, diff, dialect)
	categories := diffreport.CategoriesFor(diff, dialect)
	switch {
	case len(categories) == 0 && (!undecided.Empty() || columnsUndecided(diff)):
		fmt.Fprintf(out, "No differences planned, but %s:\n", undecidedSummary(diff, undecided))
		writeUndecided(out, undecided)
		writeUndecidedExpressions(out, diff.UndecidedExpressions)
	case len(categories) == 0 && len(diff.UndecidedExpressions) > 0:
		fmt.Fprintf(out, "No schema differences detected, but %s:\n", undecidedSummary(diff, undecided))
		writeUndecidedExpressions(out, diff.UndecidedExpressions)
	case len(categories) == 0 && len(unmodeled) > 0:
		fmt.Fprintf(out, "No schema differences detected, but %s:\n", unmodelednote.Summary(unmodeled))
		writeUnmodeled(out, unmodeled)
		return
	case len(categories) == 0:
		fmt.Fprintln(out, "No schema differences detected.")
		return
	default:
		writeDifferences(out, errOut, categories, statements, refused, dialect)
		if !undecided.Empty() {
			fmt.Fprintln(out)
			fmt.Fprintf(out, "Undecided (%d):\n", undecided.Count())
			writeUndecided(out, undecided)
		}
		if len(diff.UndecidedExpressions) > 0 {
			fmt.Fprintln(out)
			fmt.Fprintf(out, "Expressions not compared (%d):\n", len(diff.UndecidedExpressions))
			writeUndecidedExpressions(out, diff.UndecidedExpressions)
		}
	}
	if len(unmodeled) > 0 {
		fmt.Fprintln(out)
		fmt.Fprintf(out, "Not compared (%d):\n", len(unmodeled))
		writeUnmodeled(out, unmodeled)
	}
}

// writeUnmodeled names each object the comparison left out and says why.
func writeUnmodeled(out io.Writer, unmodeled []catalog.UnmodeledObject) {
	for _, entry := range unmodelednote.Entries(unmodeled) {
		fmt.Fprintf(out, "  %s: %s\n", entry.Subject, entry.Reason)
	}
}

// writeDifferences lists the change categories and then the planner's SQL for
// them, warning when the dialect's planner produced none. Under a category of
// modified tables it writes the old and new value of each changed column. That
// is the report's to say: the statements are the ones a migration would run, and
// they hold the new value only.
//
// A difference the planner refuses is among the categories, and the refusal
// follows the statements of the others.
func writeDifferences(
	out, errOut io.Writer, categories []diffreport.Category, statements []string, refused []*enumrebuild.RefusedError, dialect string,
) {
	fmt.Fprintf(out, "Differences detected (%d %s):\n", len(categories), pluralize("category", "categories", len(categories)))
	for _, category := range categories {
		fmt.Fprintf(out, "  %s (%d): %s\n", category.Name, category.Count(), strings.Join(category.Objects, ", "))
		for _, values := range category.Values {
			fmt.Fprintf(out, "    %s\n", values)
		}
	}
	fmt.Fprintln(out)

	planned := strings.TrimSpace(strings.Join(statements, "")) != ""
	if planned {
		fmt.Fprintln(out, "Reconciling SQL:")
		for _, statement := range statements {
			fmt.Fprintln(out, strings.TrimRight(statement, "\r\n"))
		}
	} else {
		fmt.Fprintln(out, "Reconciling SQL: none.")
	}
	if len(refused) > 0 {
		fmt.Fprintf(out, "\nNot planned (%d):\n", len(refused))
		for _, change := range refused {
			fmt.Fprintf(out, "  %s\n", change.Reason)
		}
	} else if !planned {
		fmt.Fprintf(
			errOut,
			"warning: the %s planner produced no statements for %s; the differences above cannot be reconciled by this dialect's planner\n",
			dialect,
			strings.Join(diffreport.Names(categories), ", "),
		)
	}
}

// writeUndecided names each undecided object by kind and name, sorted here so
// the report does not depend on the order its caller passes them in.
func writeUndecided(out io.Writer, undecided schemadiff.Diagnostics) {
	names := make([]string, 0, undecided.Count())
	for _, object := range undecidednote.Entries(undecided, "the database") {
		names = append(names, fmt.Sprintf("%s %q", object.Kind, object.Name))
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Fprintf(out, "  %s\n", name)
	}
}

// columnsUndecided reports a generated column whose expression the comparison
// could not decide. An index whose expression it could not decide does not
// count: a dev database answers for a column, and nothing answers for an index
// that has not changed.
func columnsUndecided(diff *difftypes.SchemaDiff) bool {
	return slices.ContainsFunc(diff.UndecidedExpressions, func(object difftypes.UndecidedExpression) bool { return !object.Index })
}

// undecidedSummary says what the comparison could not decide: the objects it
// withheld and the expressions it left out.
func undecidedSummary(diff *difftypes.SchemaDiff, undecided schemadiff.Diagnostics) string {
	var parts []string
	if !undecided.Empty() {
		parts = append(parts, undecidednote.Summary(undecided))
	}
	if count := len(diff.UndecidedExpressions); count > 0 {
		parts = append(parts, fmt.Sprintf("%d %s could not be compared", count, pluralize("expression", "expressions", count)))
	}
	return strings.Join(parts, ", and ")
}

// writeUndecidedExpressions names each generated column and index whose
// expression the comparison could not decide.
func writeUndecidedExpressions(out io.Writer, objects []difftypes.UndecidedExpression) {
	for _, object := range objects {
		fmt.Fprintf(out, "  %s\n", object)
	}
}

func pluralize(singular, plural string, count int) string {
	if count == 1 {
		return singular
	}
	return plural
}

// nonEmptyDiffExitCode is the answer --exit-code gives: 1 when the database
// differs from the desired schema, and 1 when the comparison could not rule
// that out.
//
// An undecided object is one the read did not look at, so the comparison
// cannot say it exists. Exiting 0 would tell a pipeline the database matches
// when nothing checked that it does. It is the same expected negative result a
// difference is -- the check ran and the database is not proven to match -- not
// a command failure, so it takes 1 rather than 2. The expression of a generated
// column the comparison could not decide is the same: the database may hold
// another one than the declared one.
func nonEmptyDiffExitCode(diff *difftypes.SchemaDiff, undecided schemadiff.Diagnostics) error {
	if diff.HasChanges() {
		return exitcode.New(1, errors.New("schema diff is non-empty"))
	}
	if !undecided.Empty() || columnsUndecided(diff) {
		return exitcode.New(1, errors.New(undecidedSummary(diff, undecided)))
	}
	return nil
}

// devDatabase is the dev database URL of a run. source names it the way the
// operator gave it, and checkUnused reports that the run opens it although no
// probe needs it ([dbcli.ChecksUnusedDevURL]).
type devDatabase struct {
	url         string
	source      urlname.Source
	checkUnused bool
}

// effectiveDevDatabase is the dev database the flag names, or the one the
// project file does where the flag names none.
func effectiveDevDatabase(cmd *cobra.Command, flag string, project projectconfig.Config) devDatabase {
	effective := dbcli.EffectiveString(cmd, devURLFlag, flag, project.StringValue(projectconfig.StringDevURL))
	return devDatabase{
		url:         effective,
		source:      dbcli.URLNames(cmd, dbURLFlag, devURLFlag, effective).Dev,
		checkUnused: dbcli.ChecksUnusedDevURL(cmd, devURLFlag),
	}
}

// resolveGeneratedExpressions asks the dev database how the target itself
// spells each declared generated expression, and returns nil options when
// nothing needs asking.
//
// Only a target that stores a REWRITE of the expression needs this, which is
// Oracle alone: it quotes and upper-cases every column reference, drops the
// spaces around operators, and adds parentheses the declaration did not carry.
// Everywhere else the stored text is the declared text and the comparison is
// already sound, so no probe is rendered (stokaro/ptah#1915). A dev URL that
// was given is opened and closed all the same.
//
// The dev URL is the flag's, or the project file's where the flag gives none.
// The project's names a database for every command, so it is opened only where
// a probe needs it.
//
// Without a dev URL the expression stays uncompared, and the comparison names
// the column in [difftypes.SchemaDiff.UndecidedExpressions].
func resolveGeneratedExpressions(
	ctx context.Context,
	service renderer.Service,
	dev devDatabase,
	connectTimeout time.Duration,
	info catalog.ServerInfo,
	declared *schemamodel.Database,
) (*config.CompareOptions, error) {
	probes, err := genexprprobe.For(ctx, service, info.Dialect, info.Capabilities, declared)
	if err != nil {
		return nil, err
	}
	if len(probes) == 0 {
		// Nothing needs asking, and a --dev-url that was given is still
		// opened, so one nothing answers on fails the run; see [devreach].
		if !dev.checkUnused {
			return nil, nil
		}
		names := urlname.Names{Target: urlname.Flag("--" + dbURLFlag), Dev: dev.source}
		_, err := devreach.Server(ctx, info.Dialect, names, dev.url, connectTimeout)
		return nil, err
	}
	if strings.TrimSpace(dev.url) == "" {
		return nil, nil
	}

	connectCtx, cancelConnect := dbcli.ConnectContext(ctx, connectTimeout)
	defer cancelConnect()
	conn, err := dbschema.ConnectToDatabase(connectCtx, dev.url)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", dev.source, err)
	}
	defer dbschema.CloseAndWarn(conn)

	resolved, err := dbexprprobe.ResolveGeneratedExpressions(ctx, conn, probes)
	if err != nil {
		return nil, err
	}
	if len(resolved) == 0 {
		return nil, nil
	}
	compareOpts := config.DefaultCompareOptions()
	compareOpts.GeneratedExpressions = resolved
	return compareOpts, nil
}

// reportSkipped writes one line for each object the comparison left out
// because the target does not serve its model and its owner skips it there,
// as a plan writes it, so "No schema differences detected." never stands
// alone over it.
func reportSkipped(errOut io.Writer, diff *difftypes.SchemaDiff) {
	if diff == nil {
		return
	}
	for _, object := range diff.SkippedFeatures {
		fmt.Fprintln(errOut, strings.ToUpper(object.Target)+": "+object.Note())
	}
	atlasschema.ReportUnmanagedOwnerPrivileges(errOut, diff.UnmanagedOwnerPrivileges)
	atlasschema.ReportUnmanagedRoleMemberships(errOut, diff.UnmanagedRoleMemberships)
	atlasschema.ReportUnmanagedDenies(errOut, diff.UnmanagedDenies)
	atlasschema.ReportUnmanagedFeatures(errOut, diff.UnmanagedFeatures)
	atlasschema.ReportUnvalidated(errOut, diff.UnvalidatedTarget)
	atlasschema.ReportUndecidedExpressions(errOut, diff.UndecidedExpressions)
	unreadtables.ReportDeclared(errOut, diff.KeptTablesDeclared)
	invalidindex.ReportReplaced(errOut, diff.InvalidIndexesReplaced)
}
