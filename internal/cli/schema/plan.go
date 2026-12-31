package schema

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"ptah.run/config/projectconfig"
	"ptah.run/core/schemamodel"
	"ptah.run/dbschema"
	"ptah.run/internal/atlasfilter"
	"ptah.run/internal/atlasschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/cli/internal/checkscan"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/movedtables"
	"ptah.run/internal/cli/internal/secretrotation"
	"ptah.run/internal/cli/internal/tablerebuild"
	"ptah.run/internal/cli/internal/valuerounding"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/errorkind"
	"ptah.run/internal/fileurl"
	"ptah.run/internal/schemafile"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/sqlitevirtual"
)

const (
	planDBURLFlag      = "db-url"
	planRootDirFlag    = "root-dir"
	planSchemaFileFlag = "schema-file"
	planDevURLFlag     = "dev-url"
	planExcludeFlag    = "exclude"
	planIncludeFlag    = "include"
	planProtectedTable = "protected-table"
	planNameFlag       = "name"
	planOutputFlag     = "output"
	planSaveFlag       = "save"
	planDryRunFlag     = "dry-run"
	planJSONFlag       = "json"
)

type schemaPlanOptions struct {
	from            string
	schemaCmd       string
	schemaFormat    string
	dbURL           string
	rootDirs        []string
	schemaFiles     []string
	devURL          string
	schemas         string
	include         []string
	includeSource   string
	exclude         []string
	excludeSources  atlasfilter.ExcludeSources
	protectedTables []string
	name            string
	output          string
	save            bool
	dryRun          bool
	jsonOutput      bool
	plainHTTP       bool
	connectTimeout  string
	configPath      string
	envName         string
}

func newSchemaPlanCommand() *cobra.Command {
	opts := schemaPlanOptions{}
	cmd := &cobra.Command{
		Use:   "plan",
		Short: "Save a fingerprinted direct apply plan",
		Long: `Compute a direct plan from --db-url or build the --from schema on an empty
--dev-url. Save a fingerprinted local plan file
(JSON, format version 1).

"ptah schema apply --plan <path>" executes the saved plan after verifying the
database still matches the plan's source fingerprint, so a reviewed plan is
exactly what runs — a drifted target refuses to execute. When an executable
provider returns native operations, the plan file records them in the
provider's own encoding beside the provider release, and apply runs them
through that release of the provider. The desired schema
comes from native schema files or OCI artifacts (--schema-file, repeatable),
or Go annotations (--root-dir, repeatable). Sources merge into one composite
schema. Pass --save or
--output <path> to write the plan file, or --dry-run to print the plan
document without saving it.

--schemas, or schemas in ptah.yaml, selects the schemas both comparison sides
see, as it does for "ptah schema apply", and the plan file records the
selection: applying the plan reads the same schemas to verify the fingerprint,
so a schema the plan never read cannot make it stale. --include selects objects
on both sides and records the selection for verification. --exclude subtracts from
the result, together with exclude in ptah.yaml or atlas.hcl, which the flag
adds to and never replaces, and the plan file records both. An extension
--ignore-extension or ignore_extensions in ptah.yaml names is neither created
nor dropped.

--json prints one versioned JSON document on standard output once the run
starts, on success and on failure: whether the plan holds changes, the plan
document with each statement's severity, the plan digest, and a typed refusal
code when planning refused. With --dry-run the document carries the plan in
place of printing it. The digest covers the plan file's bytes, which the
document does not carry: pass --output to have them. Everything written for a
person goes to standard error. A command line refused before the run starts --
an unknown flag, a flag value that does not parse, flags that cannot be
combined, a positional argument -- prints no document. --json reads no
environment variable.`,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := runSchemaPlan(cmd, opts); err != nil {
				return err
			}
			// The plan is computed and saved or printed, so an interrupt
			// arriving between here and the process exit stopped nothing. See
			// cmdutil.ReportWorkFinished.
			cmdutil.ReportWorkFinished(cmd.Context())
			return nil
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.dbURL, planDBURLFlag, "", "Live database URL for the starting state")
	flags.StringVar(&opts.from, "from", "", "Starting schema file or OCI artifact to build on --dev-url")
	flags.StringVar(&opts.schemaCmd, "schema-cmd", "", "Command that writes the desired schema to standard output")
	flags.StringVar(&opts.schemaFormat, "schema-format", "sql", "Format of the schema command output")
	cmd.MarkFlagsMutuallyExclusive(planDBURLFlag, "from")
	flags.StringArrayVar(&opts.rootDirs, planRootDirFlag, nil, "Root directory to scan for Go entities (repeatable)")
	flags.StringArrayVar(&opts.schemaFiles, planSchemaFileFlag, nil, "SQL, YAML, HCL, DBML, or OCI desired-schema source (repeatable)")
	flags.StringVar(&opts.devURL, planDevURLFlag, "", "Dev database URL; must match the target dialect when set")
	dbcli.RegisterURLScopedSchemasFlag(flags, &opts.schemas)
	flags.StringArrayVar(&opts.include, planIncludeFlag, nil, "Schema objects to include in planning (Atlas-style selectors)")
	flags.StringArrayVar(&opts.exclude, planExcludeFlag, nil, "Schema objects to exclude from planning (Atlas-style selectors)")
	// The values are read by name in nativeDiffPolicy.
	dbcli.RegisterIgnoreExtensionFlag(flags, new([]string))
	flags.StringArrayVar(&opts.protectedTables, planProtectedTable, nil,
		"Declared row set this plan refuses to change, by table or schema.table; repeat to add more. There is no override")
	flags.StringVar(&opts.name, planNameFlag, "", "Plan name recorded in the plan file")
	flags.StringVar(&opts.output, planOutputFlag, "", "Plan file output path (default <name>"+atlasschema.PlanFileSuffix+")")
	flags.BoolVar(&opts.save, planSaveFlag, false, "Save the plan to a local plan file")
	flags.BoolVar(&opts.dryRun, planDryRunFlag, false, "Print the plan file document without saving it")
	flags.BoolVar(&opts.jsonOutput, planJSONFlag, false,
		"Print the run's result as one versioned JSON document, on success and on failure")
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	dbcli.RegisterConnectTimeoutFlag(flags, &opts.connectTimeout)
	dbcli.RegisterConfigFlag(flags, &opts.configPath)
	dbcli.RegisterExternalSchemaOptInFlag(flags)
	dbcli.RegisterSchemaCommandTimeout(flags)
	dbcli.RegisterEnvFlag(flags, &opts.envName)
	disableJSONEnvBinding(flags, planJSONFlag)
	cmd.MarkFlagsMutuallyExclusive(planSaveFlag, planDryRunFlag)
	cmd.MarkFlagsMutuallyExclusive(planOutputFlag, planDryRunFlag)
	tablerebuild.Register(cmd)
	movedtables.Register(cmd)
	checkscan.Register(cmd)
	valuerounding.Register(cmd)
	secretrotation.Register(cmd)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runSchemaPlan(cmd *cobra.Command, opts schemaPlanOptions) error {
	human := opts.humanOutput(cmd)
	document := newResultDocument(cmd, opts.jsonOutput)
	// A panic skips the document write below, so without this a caller
	// parsing standard output finds nothing there. The document reports a
	// failed plan, and the panic then continues, so the process still reports
	// an internal error and exits 2.
	defer func() {
		if recovered := recover(); recovered != nil {
			document.writeOnPanic(atlasschema.NewPlanReport(atlasschema.PlanEvidence{
				Err: cmdutil.InternalError(recovered),
			}))
			panic(recovered)
		}
	}()
	evidence, err := planSchema(cmd, opts, human)
	evidence.Err = dburldisplay.RedactRecordedError(cmd.Context(), err)
	if writeErr := document.write(atlasschema.NewPlanReport(evidence)); writeErr != nil && err == nil {
		err = writeErr
	}
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	return nil
}

// planSchema computes the plan and saves or prints it as opts ask. What a
// person reads goes to human; the plan document itself goes to standard output
// only under --dry-run without --json, where it is the command's output.
//
// It returns the evidence a --json run reports, and the error the command
// fails with. The evidence carries no plan when the error is not nil, and
// carries the exclude selectors that matched nothing once the selection was
// applied, whatever the error.
//
//nolint:gocognit,gocyclo // Source selection and plan output share target and scope checks.
func planSchema(cmd *cobra.Command, opts schemaPlanOptions, human io.Writer) (result atlasschema.PlanEvidence, resultErr error) {
	if err := sqlitevirtual.ValidateExplicitURLToggle(opts.dbURL); err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	projectCfg, err := dbcli.LoadProjectConfig(cmd, opts.configPath)
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	parent := cmd.Context()
	cmd.SetContext(projectCfg.WithSchemaData(parent))
	defer cmd.SetContext(parent)
	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, opts.schemaCmd, opts.schemaFormat, projectCfg)
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	opts.dbURL = dbcli.EffectiveString(
		cmd,
		planDBURLFlag,
		opts.dbURL,
		projectCfg.StringValue(projectconfig.StringDatabaseURL),
	)
	opts.devURL = dbcli.EffectiveString(
		cmd,
		planDevURLFlag,
		opts.devURL,
		projectCfg.StringValue(projectconfig.StringDevURL),
	)
	policy, err := nativeDiffPolicy(cmd, projectCfg)
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}

	if cmd.Flags().Changed("from") {
		if strings.TrimSpace(opts.from) == "" {
			return atlasschema.PlanEvidence{}, errors.New("--from must not be empty")
		}
		if opts.devURL == "" {
			return atlasschema.PlanEvidence{}, errors.New("--dev-url is required with --from")
		}
		opts.dbURL = opts.devURL
	}
	if strings.TrimSpace(opts.dbURL) == "" {
		return atlasschema.PlanEvidence{}, dbcli.MissingProjectValue(projectCfg, fmt.Errorf("database URL is required"))
	}
	if dialect, dialectErr := atlasurl.DialectFromURL(opts.dbURL); dialectErr == nil {
		if err := sqlitevirtual.ValidateToggle(dialect); err != nil {
			return atlasschema.PlanEvidence{}, err
		}
	}
	if len(opts.rootDirs) == 0 && len(opts.schemaFiles) == 0 && len(commands) == 0 {
		return atlasschema.PlanEvidence{}, fmt.Errorf(
			"a desired schema source is required: pass --%s and/or --%s",
			planRootDirFlag, planSchemaFileFlag)
	}
	if !opts.save && strings.TrimSpace(opts.output) == "" && !opts.dryRun {
		return atlasschema.PlanEvidence{}, fmt.Errorf(
			"pass --%s or --%s <path> to write a local plan file, or --%s to preview the plan document",
			planSaveFlag, planOutputFlag, planDryRunFlag)
	}
	if strings.ContainsAny(opts.name, `/\`) {
		return atlasschema.PlanEvidence{}, fmt.Errorf("--%s must not contain path separators; use --%s to choose the plan file location", planNameFlag, planOutputFlag)
	}
	connectTimeout, err := dbcli.ParseConnectTimeout(
		dbcli.EffectiveString(
			cmd,
			dbcli.ConnectTimeoutFlagName,
			opts.connectTimeout,
			projectCfg.StringValue(projectconfig.StringMigrationConnectTimeout),
		))
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	// Resolved as `schema apply` resolves it; the plan file records the
	// result.
	schemas, err := dbcli.EffectiveSchemas(cmd, opts.schemas, projectCfg.SchemasValue(), opts.dbURL)
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}

	owners, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	// The plan file records the result, so `schema apply --plan` runs under
	// the selection the plan was computed with.
	opts.include, opts.includeSource, err = dbcli.EffectiveInclude(cmd, planIncludeFlag, opts.include, projectCfg, owners.Selections())
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	if err := atlasfilter.ValidateIncludeSelectors(opts.include, owners.Selections()); err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	opts.exclude, opts.excludeSources, err = dbcli.EffectiveExclude(cmd, planExcludeFlag, opts.exclude, projectCfg, owners.Selections())
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	loadOptions, err := dbcli.SchemaSourceOptions(cmd, projectCfg, dbcli.SchemaInputs{
		RootDirs: opts.rootDirs, Owners: owners, SchemaFiles: opts.schemaFiles, Commands: commands, PlainHTTP: opts.plainHTTP})
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	// An artifact is accepted or refused before the target is opened; see
	// [schemaload.ResolveBeforeConnect].
	resolved, isArtifact, err := schemaload.ResolveBeforeConnect(cmd.Context(), loadOptions)
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}

	var conn *dbschema.DatabaseConnection
	//nolint:nestif // An explicit source changes the allowed target and dev database options.
	if opts.from != "" {
		if fileurl.Is(opts.from) {
			opts.from, err = schemafile.LocalFilePath(opts.from)
			if err != nil {
				return atlasschema.PlanEvidence{}, err
			}
		}
		source := loadOptions
		source.RootDirs, source.Commands, source.SchemaFiles = nil, nil, []string{opts.from}
		scratch, err := atlasschema.OpenPlanBase(cmd.Context(), atlasschema.PlanBaseOptions{
			DevURL: opts.devURL, ProjectURL: projectCfg.StringValue(projectconfig.StringDatabaseURL).Value, ConnectTimeout: connectTimeout, Runtime: owners, Roots: source.ProjectEnv.RowFileRoots(nil, source.SchemaFiles),
			Load: func(ctx context.Context, conn *dbschema.DatabaseConnection) (*schemamodel.Database, error) {
				source.Dialect = conn.Info().Dialect
				source.DatabaseURL = conn.Info().URL
				source.NameFolding = conn.Info().NameFolding
				return schemaload.LoadContext(ctx, source)
			},
		})
		if err != nil {
			return atlasschema.PlanEvidence{}, err
		}
		defer func() { resultErr = errors.Join(resultErr, scratch.Close()) }()
		cmd.SetContext(scratch.Context)
		conn = scratch.Conn
		opts.devURL = ""
	} else {
		connectCtx, cancel := dbcli.ConnectContext(cmd.Context(), connectTimeout)
		defer cancel()
		conn, err = connectTarget(connectCtx, opts.dbURL)
		if err != nil {
			return atlasschema.PlanEvidence{}, fmt.Errorf("connect to --%s: %w", planDBURLFlag, errorkind.TargetConnection(err))
		}
		defer dbschema.CloseAndWarn(conn)
	}

	var desired *schemamodel.Database
	if isArtifact {
		desired = resolved.Database
	} else {
		loadOptions.Dialect = conn.Info().Dialect
		loadOptions.NameFolding = conn.Info().NameFolding
		loadOptions.DatabaseURL = conn.Info().URL
		desired, err = schemaload.LoadContext(cmd.Context(), loadOptions)
		if err != nil {
			return atlasschema.PlanEvidence{}, err
		}
	}

	runtime, err := engineruntime.Resolve(cmd.Context())
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	historyTables, err := dbcli.HistoryTables(projectCfg)
	if err != nil {
		return atlasschema.PlanEvidence{}, err
	}
	// The selectors that matched nothing are reported on a refusal too, which
	// can come after the selection was applied.
	var unmatched, unmatchedTables []string
	plan, undecided, err := atlasschema.PreparePlanFileReportingUndecided(cmd.Context(), conn, atlasschema.PlanFileOptions{
		Runtime:                  runtime,
		ProjectRoots:             loadOptions.ProjectEnv.RowFileRoots(opts.rootDirs, opts.schemaFiles),
		Name:                     opts.name,
		DevURL:                   opts.devURL,
		SkipUnusedDevURL:         !dbcli.ChecksUnusedDevURL(cmd, planDevURLFlag),
		Names:                    dbcli.URLNames(cmd, planDBURLFlag, planDevURLFlag, opts.devURL),
		ConnectTimeout:           connectTimeout,
		Desired:                  desired,
		Include:                  opts.include,
		IncludeSource:            opts.includeSource,
		Exclude:                  opts.exclude,
		ExcludeSources:           opts.excludeSources,
		HistoryTables:            historyTables,
		UnmatchedExclude:         func(selectors []string) { unmatched = selectors },
		Schemas:                  schemas,
		Policy:                   policy,
		ProtectedTables:          opts.protectedTables,
		UnmatchedProtectedTables: func(entries []string) { unmatchedTables = entries },
		Diagnostics:              cmd.ErrOrStderr(),
		// Warned about as `schema apply` warns, since this plan is what
		// `schema apply --plan` runs; see [schemascope.UndescribedRemovals].
		WarnUndescribedSchemas: true,
	})
	failed := atlasschema.PlanEvidence{UnmatchedExclude: unmatched, UnmatchedProtectedTables: unmatchedTables}
	if err != nil {
		return failed, err
	}
	if !plan.HasChanges() && len(plan.Annotations) == 0 {
		printNothingPlanned(human, undecided, 0)
		return atlasschema.PlanEvidence{Plan: &plan, Undecided: undecided, UnmatchedExclude: unmatched, UnmatchedProtectedTables: unmatchedTables}, nil
	}
	document, err := atlasschema.MarshalPlanFile(plan)
	if err != nil {
		return failed, err
	}
	evidence := atlasschema.PlanEvidence{Plan: &plan, Document: document, Undecided: undecided, UnmatchedExclude: unmatched, UnmatchedProtectedTables: unmatchedTables}
	if opts.dryRun {
		// Under --json the report carries the document, and printing it a
		// second time would put two JSON values on one stream.
		if opts.jsonOutput {
			return evidence, nil
		}
		if _, err := cmd.OutOrStdout().Write(document); err != nil {
			return failed, fmt.Errorf("write plan preview: %w", err)
		}
		return evidence, nil
	}

	printPlan(human, plan)
	path := strings.TrimSpace(opts.output)
	if path == "" {
		path = plan.Name + atlasschema.PlanFileSuffix
	}
	if err := os.WriteFile(path, document, 0o644); err != nil { // #nosec G306 -- plan files are meant to be reviewed and shared, 0644 like migration files
		return failed, fmt.Errorf("write plan file: %w", err)
	}
	fmt.Fprintf(human, "Plan saved to file://%s\n", path)
	evidence.Path = path
	return evidence, nil
}

// printPlan lists the plan's statements for a person. A plan holding native
// operations lists them by summary beside its SQL; see [printApplyUnits].
func printPlan(out io.Writer, plan atlasschema.PlanFile) {
	if !plan.HasNative() && !plan.HasInputReferences() {
		printSchemaApplyPlan(out, plan.SQL())
		return
	}
	fmt.Fprintln(out, plannedSchemaChanges)
	printApplyUnits(out, plan.UnitReports(), plan.Annotations)
}
