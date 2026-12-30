package schema

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"ptah.run/core/platform/identifier"
	"ptah.run/core/renderer"
	"ptah.run/internal/cli/internal/cmdutil"
	"ptah.run/internal/cli/internal/dbcli"
	"ptah.run/internal/cli/internal/engineruntime"
	"ptah.run/internal/cli/internal/exitcode"
	"ptah.run/internal/cli/internal/serverversion"
	"ptah.run/internal/convert/goschematodb"
	"ptah.run/internal/migrationlintreport"
	"ptah.run/internal/omissionnote"
	"ptah.run/internal/schemaload"
	"ptah.run/internal/schemascope"
	"ptah.run/internal/sqlschema"
	"ptah.run/migration/lint"
)

type schemaLintOptions struct {
	rootDirs, files, schemas                               []string
	dialect, version, config, policy, env, command, format string
	plainHTTP                                              bool
}

// NewSchemaLintCommand checks naming and declared rules over the desired state.
func NewSchemaLintCommand() *cobra.Command {
	var opts schemaLintOptions
	cmd := &cobra.Command{
		Use: "lint", Short: "Check the entire desired schema against naming and custom rules",
		Long:          "Load a desired schema without connecting to a database. Apply naming and declared rules from the project and lint configuration. Error findings exit with status 1.",
		SilenceErrors: true,
		RunE:          cmdutil.WrapRunE(func(cmd *cobra.Command, _ []string) error { return runSchemaLint(cmd, opts) }),
	}
	flags := cmd.Flags()
	flags.StringArrayVar(&opts.files, "schema-file", nil, "SQL, YAML, HCL, DBML or OCI schema source (repeatable)")
	flags.StringArrayVar(&opts.rootDirs, "root-dir", nil, "Root directory for Go entities (repeatable)")
	flags.StringSliceVar(&opts.schemas, dbcli.SchemasFlagName, nil, "Limit lint to these schemas (repeatable)")
	dbcli.RefuseEmptySchemasEnv(flags, dbcli.SchemasFlagName, "check every declared schema")
	flags.StringVar(&opts.dialect, "dialect", "", "Target dialect (required)")
	flags.StringVar(&opts.policy, "lint-config", "", "Lint policy file (default .ptah-lint.yaml in the working directory)")
	flags.StringVar(&opts.command, "schema-cmd", "", "Command that writes a desired schema to standard output")
	flags.StringVar(&opts.format, "schema-format", "sql", "Format of the schema command output")
	serverversion.Register(flags, &opts.version)
	dbcli.RegisterPlainHTTPFlag(flags, &opts.plainHTTP)
	dbcli.RegisterConfigFlag(flags, &opts.config)
	dbcli.RegisterExternalSchemaOptInFlag(flags)
	dbcli.RegisterSchemaCommandTimeout(flags)
	dbcli.RegisterEnvFlag(flags, &opts.env)
	cmdutil.ConfigureCommandArgs(cmd, cmdutil.NoPositionalArgs)
	return cmd
}

func runSchemaLint(cmd *cobra.Command, opts schemaLintOptions) error {
	ctx := cmd.Context()
	if opts.dialect == "" {
		return cmdutil.Fail(cmd, errors.New("--dialect is required for schema lint"))
	}
	runtime, err := engineruntime.Resolve(ctx, engineruntime.Dialect(opts.dialect))
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	project, err := dbcli.LoadProjectConfig(cmd, opts.config)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	schemas, err := dbcli.EffectiveSchemas(cmd, dbcli.JoinSchemas(opts.schemas), project.SchemasValue())
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	commands, err := dbcli.ResolveExternalSchemaCommands(cmd, opts.command, opts.format, project)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	if len(opts.files) == 0 && len(opts.rootDirs) == 0 && len(commands) == 0 {
		return cmdutil.Fail(cmd, errors.New("schema lint needs a desired schema source"))
	}
	options, err := dbcli.SchemaSourceOptions(cmd, project, dbcli.SchemaInputs{
		RootDirs: opts.rootDirs, Owners: runtime, SchemaFiles: opts.files, Commands: commands, PlainHTTP: opts.plainHTTP,
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	options.Dialect, options.SQLTypeNames = opts.dialect, sqlschema.EngineTypeNames
	db, err := schemaload.LoadContext(ctx, options)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	db, err = schemascope.FilterGenerated(ctx, runtime.Selections(), db, schemas)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	caps, err := validateCapabilities(opts.dialect, opts.version)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	rendered, err := renderer.RenderSchema(ctx, runtime, renderer.SchemaRequest{
		Target: engineruntime.TargetName(runtime, opts.dialect), Schema: db, Capabilities: caps, Identifiers: identifier.ForDialect(opts.dialect),
	})
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	omissionnote.Report(ctx, cmd.ErrOrStderr(), rendered.Omissions)
	schema, err := goschematodb.ToDBSchema(ctx, db, opts.dialect, runtime)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	findings, err := migrationlintreport.Desired(ctx, migrationlintreport.Options{Runtime: runtime, Dialect: opts.dialect, ConfigPath: opts.policy}, project, schema, rendered.Statements)
	if err != nil {
		return cmdutil.Fail(cmd, err)
	}
	failed := false
	for _, finding := range findings {
		fmt.Fprintf(cmd.OutOrStdout(), "%s %s: %s\n", finding.Severity, finding.Rule, finding.Message)
		failed = failed || finding.Severity == lint.SeverityError
	}
	if failed {
		return exitcode.New(1, errors.New("schema lint found errors"))
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Schema lint found %d findings.\n", len(findings))
	return nil
}
